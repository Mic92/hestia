use std::path::PathBuf;

use clap::{Args, Parser, Subcommand};

/// Default address the substituter listens on.
pub const DEFAULT_LISTEN: &str = "127.0.0.1:37515";

/// Default unix socket path for the post-build-hook listener.
pub const DEFAULT_SOCKET: &str = "/tmp/hestia/hook.sock";

#[derive(Parser, Debug)]
#[command(name = "hestia", version, about)]
pub struct Cli {
    #[command(subcommand)]
    pub command: Command,
}

#[derive(Subcommand, Debug)]
pub enum Command {
    /// Run the per-job daemon: hook listener + substituter HTTP server.
    Serve(ServeArgs),
    /// Evaluate a flake with nix-eval-jobs and emit a GitHub Actions build
    /// matrix (drv closures registered for upload).
    Matrix(MatrixArgs),
    /// Fetch a cached closure and prepare its external references.
    Prefetch(PrefetchArgs),
    /// Send $OUT_PATHS from a Nix post-build-hook to the daemon.
    Hook(HookArgs),
    /// Tell the daemon to upload pending paths and commit the manifest.
    Drain(DrainArgs),
    /// Mark/sweep garbage collection over the GHA cache (cron workflow).
    Gc(GcArgs),
}

#[derive(Args, Debug)]
pub struct ServeArgs {
    /// Unix socket path for the post-build-hook listener.
    #[arg(long, default_value = DEFAULT_SOCKET)]
    pub socket: PathBuf,

    /// Address for the substituter HTTP server.
    #[arg(long, default_value = DEFAULT_LISTEN)]
    pub listen: String,

    /// Drain and exit after this many seconds without activity.
    #[arg(long, value_name = "SECONDS")]
    pub idle_exit: Option<u64>,

    /// Branch name for the manifest root key
    /// [default: $GITHUB_REF_NAME, or "local"].
    #[arg(long)]
    pub branch: Option<String>,

    /// Workflow name for the manifest root key
    /// [default: the file name in $GITHUB_WORKFLOW_REF, or none].
    #[arg(long)]
    pub workflow: Option<String>,

    /// Nix system string for the manifest root key [default: detected].
    #[arg(long)]
    pub system: Option<String>,

    /// Skip paths signed by an upstream cache instead of caching them.
    #[arg(long)]
    pub upstream_cache_filter: bool,

    /// Signing key names treated as upstream caches by
    /// --upstream-cache-filter. Repeatable
    /// [default: every key not passed as --local-key-name].
    #[arg(
        long = "upstream-cache-key-name",
        value_name = "KEY_NAME",
        // Without the filter flag the names are discarded; rejecting the
        // combination beats silently ignoring an explicit configuration.
        requires = "upstream_cache_filter"
    )]
    pub upstream_cache_key_names: Vec<String>,

    /// Signing key names of this runner's own builds, which
    /// --upstream-cache-filter keeps caching when no
    /// --upstream-cache-key-name is passed. Repeatable.
    #[arg(
        long = "local-key-name",
        value_name = "KEY_NAME",
        requires = "upstream_cache_filter"
    )]
    pub local_key_names: Vec<String>,

    /// Apply --upstream-cache-filter to registered derivation closures.
    /// Use `hestia prefetch` to retain bulk closure fetching.
    #[arg(long, requires = "upstream_cache_filter")]
    pub filter_drv_closures: bool,

    /// Push built paths only; do not expand them to their runtime closure.
    #[arg(long)]
    pub no_closure: bool,

    /// Serve the cache for substitution but never write to it (no
    /// uploads, no manifest commits).
    #[arg(long)]
    pub read_only: bool,

    /// Write manifests to the pull-request family and read it unioned with
    /// the default branch's. Implied when $GITHUB_REF is refs/pull/*.
    #[arg(long)]
    pub pr_manifest: bool,

    /// Nix store database to read path metadata from.
    #[arg(long, default_value = crate::pathinfo::DEFAULT_DB_PATH)]
    pub db_path: PathBuf,

    /// Wait up to 60s at startup until the loaded manifest's version is at
    /// least this (0 = don't wait). Build jobs pass the version committed
    /// by an eval job so its drv closures are visible despite GHA cache
    /// lookup lag.
    #[arg(long, value_name = "N", default_value_t = 0)]
    pub wait_manifest_version: u64,
}

#[derive(Args, Debug)]
pub struct MatrixArgs {
    /// Flake installable passed to nix-eval-jobs.
    #[arg(long, default_value = ".#checks")]
    pub flake: String,

    /// nix-eval-jobs command, split on whitespace; extra arguments may be
    /// appended (e.g. "nix run nixpkgs#nix-eval-jobs -- --workers 4").
    #[arg(long, default_value = "nix-eval-jobs", value_name = "CMD")]
    pub nix_eval_jobs: String,

    /// Runner mapping override: <system>=<label>[,<label>...]. Repeatable.
    #[arg(long = "runner", value_name = "SYSTEM=LABELS")]
    pub runners: Vec<String>,

    /// Skip jobs whose system has no runner mapping instead of failing.
    #[arg(long)]
    pub skip_unmapped_systems: bool,

    /// Prefix prepended (dot-joined) to every attr in the matrix.
    #[arg(long, default_value = "")]
    pub attr_prefix: String,

    /// Unix socket path of the running daemon.
    #[arg(long, default_value = DEFAULT_SOCKET)]
    pub socket: PathBuf,

    /// Maximum time to wait for the drv upload to finish, in seconds.
    #[arg(long, value_name = "SECONDS", default_value_t = 300)]
    pub drain_timeout: u64,
}

#[derive(Args, Debug)]
pub struct PrefetchArgs {
    /// Address of the running Hestia server
    /// [default: $HESTIA_LISTEN, or 127.0.0.1:37515].
    #[arg(long)]
    pub listen: Option<String>,

    /// Store paths to prefetch; `<drvPath>^*` installables are accepted.
    #[arg(required = true, value_name = "STORE_PATH")]
    pub paths: Vec<String>,
}

#[derive(Args, Debug)]
pub struct HookArgs {
    /// Unix socket path of the running daemon.
    #[arg(long, default_value = DEFAULT_SOCKET)]
    pub socket: PathBuf,

    /// Store paths to register; falls back to $OUT_PATHS if empty.
    #[arg(value_name = "PATH")]
    pub paths: Vec<PathBuf>,
}

#[derive(Args, Debug)]
pub struct DrainArgs {
    /// Unix socket path of the running daemon.
    #[arg(long, default_value = DEFAULT_SOCKET)]
    pub socket: PathBuf,

    /// Maximum time to wait for the upload to finish, in seconds.
    #[arg(long, value_name = "SECONDS", default_value_t = 300)]
    pub timeout: u64,
}

#[derive(Args, Debug)]
pub struct GcArgs {
    /// Plan only; do not upload, repack, or delete anything.
    #[arg(long)]
    pub dry_run: bool,

    /// Grace period in days before unreachable paths become garbage.
    #[arg(long, value_name = "DAYS", default_value_t = 3)]
    pub grace: u64,

    /// Paths pushed within this many days are kept even when unreachable.
    #[arg(long, value_name = "DAYS", default_value_t = 14)]
    pub push_ttl: u64,

    /// Roots not updated for this many days are dropped.
    #[arg(long, value_name = "DAYS", default_value_t = 14)]
    pub root_ttl: u64,

    /// Packs not accessed for this many days get an LRU touch.
    #[arg(long, value_name = "DAYS", default_value_t = 4)]
    pub touch_age: u64,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(args: &[&str]) -> Cli {
        Cli::try_parse_from(args).expect("arguments should parse")
    }

    #[test]
    fn serve_defaults_and_flags() {
        let cli = parse(&["hestia", "serve"]);
        let Command::Serve(args) = cli.command else {
            panic!("expected serve");
        };
        assert_eq!(args.listen, DEFAULT_LISTEN);
        assert_eq!(args.socket, PathBuf::from(DEFAULT_SOCKET));
        assert_eq!(args.idle_exit, None);

        assert_eq!(args.branch, None);
        assert_eq!(args.workflow, None);
        assert_eq!(args.system, None);
        assert!(!args.upstream_cache_filter);
        assert!(!args.filter_drv_closures);
        assert!(!args.no_closure);
        assert!(!args.read_only);
        assert!(args.upstream_cache_key_names.is_empty());
        assert!(args.local_key_names.is_empty());
        assert_eq!(
            args.db_path,
            PathBuf::from(crate::pathinfo::DEFAULT_DB_PATH)
        );

        let cli = parse(&[
            "hestia",
            "serve",
            "--socket",
            "/run/hestia.sock",
            "--listen",
            "0.0.0.0:8080",
            "--idle-exit",
            "120",
            "--branch",
            "main",
            "--workflow",
            "nightly.yml",
            "--system",
            "riscv64-linux",
            "--upstream-cache-filter",
            "--upstream-cache-key-name",
            "cache.nixos.org-1",
            "--upstream-cache-key-name",
            "company-cache-1",
            "--filter-drv-closures",
            "--no-closure",
            "--read-only",
            "--db-path",
            "/custom/db.sqlite",
        ]);
        let Command::Serve(args) = cli.command else {
            panic!("expected serve");
        };
        assert_eq!(args.socket, PathBuf::from("/run/hestia.sock"));
        assert_eq!(args.listen, "0.0.0.0:8080");
        assert_eq!(args.idle_exit, Some(120));
        assert_eq!(args.branch.as_deref(), Some("main"));
        assert_eq!(args.workflow.as_deref(), Some("nightly.yml"));
        assert_eq!(args.system.as_deref(), Some("riscv64-linux"));
        assert!(args.upstream_cache_filter);
        assert!(args.filter_drv_closures);
        assert!(args.no_closure);
        assert!(args.read_only);
        assert_eq!(
            args.upstream_cache_key_names,
            vec![
                "cache.nixos.org-1".to_string(),
                "company-cache-1".to_string()
            ]
        );
        assert_eq!(args.db_path, PathBuf::from("/custom/db.sqlite"));
    }

    #[test]
    fn upstream_key_names_require_the_filter_flag() {
        // Without `requires`, an explicit key name would parse fine and be
        // silently discarded by serve::run's empty-filter branch.
        assert!(
            Cli::try_parse_from([
                "hestia",
                "serve",
                "--upstream-cache-key-name",
                "company-cache-1",
            ])
            .is_err()
        );
    }

    #[test]
    fn filtering_drv_closures_requires_the_filter_flag() {
        assert!(Cli::try_parse_from(["hestia", "serve", "--filter-drv-closures"]).is_err());
    }

    #[test]
    fn hook_paths_and_socket() {
        let cli = parse(&["hestia", "hook"]);
        let Command::Hook(args) = cli.command else {
            panic!("expected hook");
        };
        assert!(args.paths.is_empty());
        assert_eq!(args.socket, PathBuf::from(DEFAULT_SOCKET));

        let cli = parse(&[
            "hestia",
            "hook",
            "--socket",
            "/run/hestia.sock",
            "/nix/store/aaaa-foo",
            "/nix/store/bbbb-bar",
        ]);
        let Command::Hook(args) = cli.command else {
            panic!("expected hook");
        };
        assert_eq!(args.socket, PathBuf::from("/run/hestia.sock"));
        assert_eq!(
            args.paths,
            vec![
                PathBuf::from("/nix/store/aaaa-foo"),
                PathBuf::from("/nix/store/bbbb-bar"),
            ]
        );
    }

    #[test]
    fn drain_timeout() {
        let cli = parse(&["hestia", "drain"]);
        let Command::Drain(args) = cli.command else {
            panic!("expected drain");
        };
        assert_eq!(args.timeout, 300);

        let cli = parse(&["hestia", "drain", "--timeout", "60"]);
        let Command::Drain(args) = cli.command else {
            panic!("expected drain");
        };
        assert_eq!(args.timeout, 60);
    }

    #[test]
    fn gc_flags() {
        // Pin the default GC policy values.
        let cli = parse(&["hestia", "gc"]);
        let Command::Gc(args) = cli.command else {
            panic!("expected gc");
        };
        assert!(!args.dry_run);
        assert_eq!(args.grace, 3);
        assert_eq!(args.push_ttl, 14);
        assert_eq!(args.root_ttl, 14);
        assert_eq!(args.touch_age, 4);

        let cli = parse(&[
            "hestia",
            "gc",
            "--dry-run",
            "--grace",
            "14",
            "--push-ttl",
            "30",
            "--root-ttl",
            "60",
            "--touch-age",
            "2",
        ]);
        let Command::Gc(args) = cli.command else {
            panic!("expected gc");
        };
        assert!(args.dry_run);
        assert_eq!(args.grace, 14);
        assert_eq!(args.push_ttl, 30);
        assert_eq!(args.root_ttl, 60);
        assert_eq!(args.touch_age, 2);
    }

    #[test]
    fn unknown_subcommand_rejected() {
        assert!(Cli::try_parse_from(["hestia", "frobnicate"]).is_err());
    }
}
