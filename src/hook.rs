//! `hestia hook`: the post-build-hook client.
//!
//! Nix runs this after every successful build with the built outputs in
//! `$OUT_PATHS` (space-separated). The hook forwards them to the daemon
//! over the unix socket and exits.
//!
//! **This command must always exit 0.** A failing post-build-hook fails
//! the nix build that triggered it. On ephemeral runners losing a path
//! registration is harmless (the path gets rebuilt and re-registered on a
//! future run); on persistent runners a leaf path may stay uncached until
//! the local store is GC'd, because Nix never rebuilds a still-valid path
//! and so never fires the hook for it again. Failing a build over it is
//! worse either way. All errors go to stderr only.

use std::fs::File;
use std::io::Read as _;
use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Duration;

use crate::cli::HookArgs;
use crate::protocol::{self, Request};

/// Environment variable Nix sets for post-build-hooks.
pub const OUT_PATHS_ENV: &str = "OUT_PATHS";

/// Environment variable Nix sets to the derivation that was built.
pub const DRV_PATH_ENV: &str = "DRV_PATH";

/// How long the hook waits for the daemon before giving up.
///
/// The daemon only buffers paths in memory, so the round-trip is
/// milliseconds; the timeout exists so a wedged daemon can never stall
/// nix builds indefinitely.
pub const HOOK_TIMEOUT: Duration = Duration::from_secs(10);

/// Collect the store paths to register: explicit CLI arguments win,
/// otherwise fall back to `$OUT_PATHS` (space-separated, as Nix sets it).
pub fn collect_paths(arg_paths: &[PathBuf], out_paths_env: Option<&str>) -> Vec<String> {
    if !arg_paths.is_empty() {
        return arg_paths
            .iter()
            .map(|path| path.to_string_lossy().into_owned())
            .collect();
    }
    out_paths_env
        .unwrap_or_default()
        .split_whitespace()
        .map(str::to_string)
        .collect()
}

/// Maximum prefix read from a `.drv` file when checking for fixed outputs.
const DRV_HEADER_READ_LIMIT: u64 = 4096;

/// Whether a derivation in ATerm form has a fixed output: a single output
/// with a path, a hash algorithm, and a hash. Anything else counts as not
/// fixed, so that it is still cached.
pub fn is_fixed_output(drv: &str) -> bool {
    // Derive([("out","<path>","<hash algo>","<hash>")],...
    let Some(rest) = drv.strip_prefix(r#"Derive([("out",""#) else {
        return false;
    };
    let Some((output, _)) = rest.split_once(r#"")],"#) else {
        return false;
    };
    let fields: Vec<&str> = output.split(r#"",""#).collect();
    matches!(fields[..], [path, algo, hash] if !path.is_empty() && !algo.is_empty() && !hash.is_empty())
}

/// Read up to [`DRV_HEADER_READ_LIMIT`] bytes from `drv_path` and check
/// whether its leading valid UTF-8 prefix describes a fixed output.
fn drv_is_fixed_output(drv_path: &str) -> bool {
    let Ok(file) = File::open(drv_path) else {
        return false;
    };
    let mut buf = Vec::new();
    if file
        .take(DRV_HEADER_READ_LIMIT)
        .read_to_end(&mut buf)
        .is_err()
    {
        return false;
    }
    let prefix = match std::str::from_utf8(&buf) {
        Ok(s) => s,
        Err(e) => std::str::from_utf8(&buf[..e.valid_up_to()]).unwrap_or(""),
    };
    is_fixed_output(prefix)
}

/// Send paths to the daemon. Returns the number of paths the daemon has
/// buffered after the add.
pub async fn send_paths(args: &HookArgs, paths: Vec<String>) -> Result<usize, protocol::Error> {
    let request = Request::Add { paths };
    let response = protocol::roundtrip(&args.socket, &request).await?;
    Ok(response.buffered.unwrap_or(0))
}

pub async fn run(args: &HookArgs) -> ExitCode {
    if args.skip_fods
        && let Ok(drv_path) = std::env::var(DRV_PATH_ENV)
        && drv_is_fixed_output(&drv_path)
    {
        eprintln!("hestia hook: skipping fixed-output derivation {drv_path}");
        return ExitCode::SUCCESS;
    }

    let out_paths = std::env::var(OUT_PATHS_ENV).ok();
    let paths = collect_paths(&args.paths, out_paths.as_deref());

    if paths.is_empty() {
        eprintln!("hestia hook: no paths given and ${OUT_PATHS_ENV} is empty; nothing to do");
        return ExitCode::SUCCESS;
    }

    let count = paths.len();
    match tokio::time::timeout(HOOK_TIMEOUT, send_paths(args, paths)).await {
        Ok(Ok(buffered)) => {
            eprintln!("hestia hook: registered {count} path(s), {buffered} buffered for upload");
        }
        // Most error variants occur after the daemon was reached, so do
        // not claim it was unreachable.
        Ok(Err(err)) => {
            eprintln!(
                "hestia hook: daemon at {} did not accept the paths: {err} \
                 (build continues; paths will be re-pushed on a future run)",
                args.socket.display()
            );
        }
        Err(_) => {
            eprintln!(
                "hestia hook: daemon at {} did not respond within {}s \
                 (build continues; paths will be re-pushed on a future run)",
                args.socket.display(),
                HOOK_TIMEOUT.as_secs()
            );
        }
    }

    // Never fail the build (see module docs).
    ExitCode::SUCCESS
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn explicit_arguments_win_over_out_paths() {
        let args = vec![PathBuf::from("/nix/store/aaa-explicit")];
        let paths = collect_paths(&args, Some("/nix/store/bbb-from-env"));
        assert_eq!(paths, vec!["/nix/store/aaa-explicit".to_string()]);
    }

    #[test]
    fn out_paths_is_split_on_whitespace() {
        // Nix separates multiple outputs with single spaces; be liberal and
        // accept any whitespace (newlines, multiple spaces).
        let paths = collect_paths(
            &[],
            Some("/nix/store/aaa-foo /nix/store/bbb-bar\n/nix/store/ccc-baz"),
        );
        assert_eq!(
            paths,
            vec![
                "/nix/store/aaa-foo".to_string(),
                "/nix/store/bbb-bar".to_string(),
                "/nix/store/ccc-baz".to_string(),
            ]
        );
    }

    #[test]
    fn empty_inputs_produce_no_paths() {
        assert!(collect_paths(&[], None).is_empty());
        assert!(collect_paths(&[], Some("")).is_empty());
        assert!(collect_paths(&[], Some("   \n  ")).is_empty());
    }

    #[test]
    fn only_a_single_output_with_path_and_hash_is_fixed() {
        let fixed = |outputs: &str| is_fixed_output(&format!("Derive([{outputs}],[],[])"));
        assert!(fixed(r#"("out","/nix/store/a-src","r:sha256","beef")"#));
        // input-addressed
        assert!(!fixed(r#"("out","/nix/store/a-pkg","","")"#));
        // missing hash algorithm
        assert!(!fixed(r#"("out","/nix/store/a-src","","beef")"#));
        // content-addressed, path not known before the build
        assert!(!fixed(r#"("out","","r:sha256","")"#));
        assert!(!fixed(
            r#"("out","/nix/store/a-pkg","",""),("dev","/nix/store/b-pkg-dev","","")"#
        ));
        assert!(!is_fixed_output(""));
    }

    #[test]
    fn drv_is_fixed_output_ignores_trailing_non_utf8() {
        let dir = tempfile::tempdir().unwrap();
        let drv = dir.path().join("non-utf8.drv");
        let mut bytes = br#"Derive([("out","/nix/store/a-src","sha256","beef")],["#.to_vec();
        bytes.extend_from_slice(&[0xff, 0xfe]);
        std::fs::write(&drv, bytes).unwrap();
        assert!(drv_is_fixed_output(drv.to_str().unwrap()));
    }
}
