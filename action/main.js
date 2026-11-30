// hestia-cache action, main entry point.
//
// Runs as a JS action because the GHA cache tokens (ACTIONS_RUNTIME_TOKEN,
// ACTIONS_RESULTS_URL) are only injected into the environment of JS actions,
// never into `run:` steps -- and because only JS actions get a native
// `post:` hook for the drain step.
//
// No npm dependencies on purpose: node builtins plus workflow commands
// replace @actions/core, so the action needs no bundling step.

'use strict';

const crypto = require('crypto');
const fs = require('fs');
const os = require('os');
const path = require('path');
const net = require('net');
const { spawn, spawnSync } = require('child_process');

// ---------------------------------------------------------------------------
// Tiny replacements for @actions/core
// ---------------------------------------------------------------------------

/**
 * Append a name/value pair to a runner file command (GITHUB_ENV,
 * GITHUB_STATE). Uses the heredoc form like @actions/core: the simple
 * `name=value` form would let a value with an embedded newline inject
 * extra entries.
 */
function fileCommand(file, name, value) {
  const delimiter = `ghadelimiter_${crypto.randomUUID()}`;
  if (String(value).includes(delimiter)) {
    throw new Error(`value of ${name} contains the file command delimiter`);
  }
  fs.appendFileSync(process.env[file], `${name}<<${delimiter}\n${value}\n${delimiter}\n`);
}

/** Export an environment variable to this process and all later job steps. */
function exportVariable(name, value) {
  process.env[name] = value;
  fileCommand('GITHUB_ENV', name, value);
}

/** Read an action input (the runner exposes them as INPUT_* variables). */
function getInput(name) {
  return (process.env[`INPUT_${name.toUpperCase()}`] || '').trim();
}

function readOnly() {
  return getInput('read-only') === 'true';
}

/**
 * Save a value for this invocation's post step (the runner exposes it there
 * as STATE_<name>). Unlike exported environment variables, state is not
 * shared between invocations: a job that runs this action twice gets two
 * post steps, each draining its own daemon.
 */
function saveState(name, value) {
  fileCommand('GITHUB_STATE', name, value);
}

function fail(message) {
  console.error(`::error::${message}`);
  process.exit(1);
}

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

// On GitHub Enterprise Server, GITHUB_ACTION_REPOSITORY names a repo on the
// instance; hardcoding public hosts would leak the instance token to
// api.github.com and let a same-named public repo supply the binary.
const apiBase = process.env.GITHUB_API_URL || 'https://api.github.com';
const serverBase = process.env.GITHUB_SERVER_URL || 'https://github.com';

/**
 * Compare release tags like v0.1.0-alpha.10: dot/dash segments compared
 * numerically where numeric, with a release outranking its prereleases.
 */
function compareTags(a, b) {
  const parse = (t) =>
    t
      .replace(/^v/, '')
      .split(/[.-]/)
      .map((p) => (/^\d+$/.test(p) ? Number(p) : p));
  const pa = parse(a);
  const pb = parse(b);
  for (let i = 0; i < Math.max(pa.length, pb.length); i++) {
    const x = pa[i];
    const y = pb[i];
    if (x === y) continue;
    if (x === undefined) return 1; // 1.0.0 > 1.0.0-alpha.1
    if (y === undefined) return -1;
    if (typeof x !== typeof y) return typeof x === 'number' ? -1 : 1;
    return x < y ? -1 : 1;
  }
  return 0;
}

/** Ask the kernel for a free TCP port on the loopback interface. */
function pickFreePort() {
  return new Promise((resolve, reject) => {
    const server = net.createServer();
    server.on('error', reject);
    server.listen(0, '127.0.0.1', () => {
      const { port } = server.address();
      server.close(() => resolve(port));
    });
  });
}

// ---------------------------------------------------------------------------
// Setup steps
// ---------------------------------------------------------------------------

/** Capture the cache API tokens and re-export them for later shell steps. */
function captureTokens() {
  const token = process.env.ACTIONS_RUNTIME_TOKEN || '';
  const resultsUrl = process.env.ACTIONS_RESULTS_URL || '';
  if (!token || !resultsUrl) {
    fail(
      'ACTIONS_RUNTIME_TOKEN / ACTIONS_RESULTS_URL are not present in the action ' +
        'environment; hestia cannot talk to the GitHub Actions cache API'
    );
  }
  // The runtime token is a credential: mask it in logs before exporting.
  console.log(`::add-mask::${token}`);
  exportVariable('ACTIONS_RUNTIME_TOKEN', token);
  exportVariable('ACTIONS_RESULTS_URL', resultsUrl);
  console.log('hestia-cache: cache tokens captured and exported');
}

/**
 * Verify a downloaded release binary against GitHub's attestation API.
 *
 * The lookup is scoped to `repo` and keyed by content digest, so a match
 * proves the binary was built by that repository's release workflow. The
 * Sigstore signature is not checked (that needs a full Sigstore client);
 * the trust anchor is the GitHub API over TLS, the same anchor the release
 * download relies on.
 */
async function verifyAttestation(repo, assetName, digest, token) {
  const url = `${apiBase}/repos/${repo}/attestations/sha256:${digest}`;
  const headers = {
    Accept: 'application/vnd.github+json',
    'X-GitHub-Api-Version': '2022-11-28',
  };
  if (token) {
    headers.Authorization = `Bearer ${token}`;
  }
  const response = await fetch(url, { headers });
  if (!response.ok) {
    fail(`attestation lookup failed: HTTP ${response.status} for ${url}`);
  }
  const attestations = (await response.json()).attestations || [];
  if (attestations.length === 0) {
    fail(
      `no build attestation found for ${assetName} (sha256:${digest}) in ${repo}; ` +
        'refusing to run an unverified binary'
    );
  }

  // The API does not always inline the bundle (sometimes there is only a
  // compressed bundle_url), so logging the building workflow is best effort.
  let builtBy = '';
  for (const attestation of attestations) {
    try {
      const statement = JSON.parse(
        Buffer.from(attestation.bundle.dsseEnvelope.payload, 'base64').toString('utf8')
      );
      const workflow = statement.predicate.buildDefinition.externalParameters.workflow;
      builtBy = `, built by ${workflow.repository}/${workflow.path}@${workflow.ref}`;
      break;
    } catch {
      // No inline bundle; the digest lookup above already verified.
    }
  }
  console.log(`hestia-cache: attestation verified for ${assetName} (sha256:${digest})${builtBy}`);
}

/**
 * Resolve "latest" to the actual tag name of the newest GitHub release.
 * Falls back to the GitHub API for the repository this action was loaded
 * from, so forks resolve their own releases.
 */
async function resolveVersion(version) {
  if (version !== 'latest') return version;
  const repo = process.env.GITHUB_ACTION_REPOSITORY || 'Mic92/hestia';
  // /releases/latest skips prereleases, so list recent releases and pick
  // the highest published (non-draft) version. The list endpoint orders by
  // creation date, so a hotfix for an older line would otherwise downgrade
  // every 'latest' consumer.
  const url = `${apiBase}/repos/${repo}/releases?per_page=10`;
  const headers = { Accept: 'application/vnd.github+json' };
  const token = getInput('github-token');
  if (token) headers.Authorization = `Bearer ${token}`;
  const response = await fetch(url, { headers });
  if (!response.ok) {
    fail(`failed to resolve latest release: HTTP ${response.status} from ${url}`);
  }
  const releases = (await response.json()).filter((r) => !r.draft);
  if (!releases.length) {
    fail(`no published releases found for ${repo}`);
  }
  releases.sort((a, b) => compareTags(b.tag_name, a.tag_name));
  const tag = releases[0].tag_name;
  console.log(`hestia-cache: resolved 'latest' to ${tag}`);
  return tag;
}

/** Install the hestia binary into installDir; returns its path. */
async function installBinary(installDir) {
  const target = path.join(installDir, 'hestia');
  const binary = getInput('binary');
  let version = getInput('version');

  if (binary) {
    console.log(`hestia-cache: installing from local binary ${binary}`);
    fs.copyFileSync(binary, target);
  } else {
    version = await resolveVersion(version);
    const arch = { x64: 'x86_64', arm64: 'aarch64' }[process.arch] || process.arch;
    // Must match the release.yml build matrix; there is no x86_64-darwin
    // asset, so Intel macs need a locally built binary.
    const supported = ['x86_64-linux', 'aarch64-linux', 'aarch64-darwin'];
    const system = `${arch}-${process.platform}`;
    if (!supported.includes(system)) {
      fail(
        `no release binary is published for ${system}; ` +
          "pass the 'binary' input to use a locally built hestia"
      );
    }
    // GITHUB_ACTION_REPOSITORY points at the repo this action was loaded
    // from, so forks automatically download their own releases.
    const repo = process.env.GITHUB_ACTION_REPOSITORY || 'Mic92/hestia';
    const assetName = `hestia-${arch}-${process.platform}`;
    const url = `${serverBase}/${repo}/releases/download/${version}/${assetName}`;
    console.log(`hestia-cache: downloading ${url}`);
    const response = await fetch(url, { redirect: 'follow' });
    if (!response.ok) {
      fail(`download failed: HTTP ${response.status} for ${url}`);
    }
    const data = Buffer.from(await response.arrayBuffer());
    const digest = crypto.createHash('sha256').update(data).digest('hex');
    await verifyAttestation(repo, assetName, digest, getInput('github-token'));
    fs.writeFileSync(target, data);
  }
  fs.chmodSync(target, 0o755);
  return target;
}

/** Write the post-build-hook shim (Nix needs a program, not a subcommand). */
function writeHookShim(installDir, hestiaBin, socket) {
  const shim = path.join(installDir, 'post-build-hook');
  fs.writeFileSync(
    shim,
    '#!/bin/sh\n' +
      '# Forwards $OUT_PATHS of every local build to the hestia daemon.\n' +
      '# Always exits 0: a failing post-build-hook would fail the build itself.\n' +
      `exec "${hestiaBin}" hook --socket "${socket}"\n`
  );
  fs.chmodSync(shim, 0o755);
  return shim;
}

/**
 * Wire hestia into nix.conf:
 *
 * - ?trusted=true   -> Nix accepts unsigned narinfos from this substituter
 *                      (hestia serves locally-built, unsigned paths).
 * - ?priority=30    -> ahead of cache.nixos.org (40): locally-built paths
 *                      come from hestia, everything else from upstream.
 * - fallback = true -> if a cached path disappears mid-job (LRU eviction),
 *                      Nix rebuilds instead of failing.
 *
 * The settings live in a private nix.conf registered via
 * NIX_USER_CONF_FILES, not in /etc/nix/nix.conf: needs no sudo and no
 * nix-daemon restart (restarting needs systemd or launchd, which
 * self-hosted runners may not have). With a multi-user install, nix
 * forwards settings from trusted users to the daemon, so the
 * post-build-hook still fires; GitHub-hosted runners put the runner user
 * in trusted-users.
 */
function configureNix(installDir, listen, hookShim) {
  // nix has a single post-build-hook slot and our conf wins (applied last,
  // see below): warn instead of silently disabling a pre-existing hook.
  const show = hookShim
    ? spawnSync('nix', ['config', 'show', 'post-build-hook'], { encoding: 'utf8' })
    : { status: 1 };
  const previousHook = show.status === 0 ? show.stdout.trim() : '';
  if (previousHook) {
    console.log(
      `::warning::hestia-cache: replacing existing post-build-hook ${previousHook}; ` +
        'it will no longer fire'
    );
  }

  const conf = path.join(installDir, 'nix.conf');
  fs.writeFileSync(
    conf,
    '# written by the hestia-cache action\n' +
      `extra-substituters = http://${listen}?trusted=true&priority=30\n` +
      (hookShim ? `post-build-hook = ${hookShim}\n` : '') +
      'fallback = true\n' +
      // Without this, nix's on-disk narinfo cache remembers a 404 for an
      // hour: on persistent self-hosted runners the next job would skip
      // querying hestia for paths the previous job just uploaded.
      'narinfo-cache-negative-ttl = 0\n'
  );

  // Prepend to the search path: nix applies user conf files in reverse
  // list order, so the first file wins conflicting settings -- our hook
  // and substituter take effect even if the user configures their own.
  const home = process.env.XDG_CONFIG_HOME || path.join(os.homedir(), '.config');
  const dirs = (process.env.XDG_CONFIG_DIRS || '/etc/xdg').split(':');
  const defaults = [home, ...dirs].map((dir) => path.join(dir, 'nix', 'nix.conf')).join(':');
  const existing = process.env.NIX_USER_CONF_FILES || defaults;
  exportVariable('NIX_USER_CONF_FILES', `${conf}:${existing}`);

  warnIfHookCannotFire();
}

/**
 * The post-build-hook only fires when nix accepts it from this user:
 * single-user installs (writable store) or members of trusted-users.
 */
function warnIfHookCannotFire() {
  try {
    fs.accessSync('/nix/store', fs.constants.W_OK);
    return; // single-user install: no daemon involved
  } catch {
    // Multi-user: the daemon only honors the hook for trusted users.
  }
  const show = spawnSync('nix', ['config', 'show', 'trusted-users'], { encoding: 'utf8' });
  if (show.status !== 0) {
    return; // cannot determine; stay quiet
  }
  const trusted = show.stdout.trim().split(/\s+/).filter(Boolean);
  if (trusted.some((entry) => entry.startsWith('@'))) {
    return; // trust via group membership is possible; avoid a false alarm
  }
  const user = os.userInfo().username;
  if (!trusted.includes(user) && !trusted.includes('*')) {
    console.log(
      `::warning::hestia-cache: ${user} is not in nix trusted-users; ` +
        'nix will ignore both the hestia substituter and the post-build-hook ' +
        '(nothing will be restored from or saved to the cache)'
    );
  }
}

/**
 * Extract key names (everything before `:`) from Nix public key strings.
 */
function parseKeyNames(keys) {
  return keys.map((k) => String(k).split(':')[0]).filter(Boolean);
}

/**
 * Auto-discover trusted public key names from the active Nix configuration
 * (`nix config show --json`) and, if present, `./flake.nix` `nixConfig`.
 * Returns `[]` if Nix is unavailable or no keys are found (letting
 * `hestia serve` fall back to its built-in default `cache.nixos.org-1`).
 */
function discoverUpstreamKeyNames() {
  const discovered = new Set();

  const cfg = spawnSync('nix', ['config', 'show', '--json'], {
    encoding: 'utf8',
    timeout: 5000,
    stdio: ['ignore', 'pipe', 'ignore'],
  });
  if (cfg.status === 0 && cfg.stdout) {
    try {
      const parsed = JSON.parse(cfg.stdout);
      const keys = parsed['trusted-public-keys']?.value || [];
      for (const name of parseKeyNames(keys)) {
        discovered.add(name);
      }
    } catch {
      // Malformed JSON; ignore and continue to flake/default fallback.
    }
  }

  const flakePath = path.join(process.cwd(), 'flake.nix');
  if (fs.existsSync(flakePath)) {
    const flakeExpr =
      '(let f = import ./flake.nix; c = f.nixConfig or {}; toList = v: if builtins.isList v then v else builtins.filter (x: builtins.isString x && x != "") (builtins.split "[[:space:]]+" v); in (toList (c.extra-trusted-public-keys or [])) ++ (toList (c.trusted-public-keys or [])))';
    const flakeEval = spawnSync(
      'nix',
      ['eval', '--impure', '--json', '--expr', flakeExpr],
      {
        encoding: 'utf8',
        timeout: 5000,
        stdio: ['ignore', 'pipe', 'ignore'],
      }
    );
    if (flakeEval.status === 0 && flakeEval.stdout) {
      try {
        const keys = JSON.parse(flakeEval.stdout);
        if (Array.isArray(keys)) {
          for (const name of parseKeyNames(keys)) {
            discovered.add(name);
          }
        }
      } catch {
        // Ignore parse errors; system nix.conf keys still apply.
      }
    }
  }

  return [...discovered];
}

/**
 * Extra `hestia serve` flags from optional inputs. Only emitted when set,
 * so older release binaries (which lack these flags) keep working with the
 * default inputs.
 */
function serveFlags() {
  const flags = [];
  const filterEnabled = getInput('upstream-cache-filter') === 'true';
  const explicitKeyNames = getInput('upstream-cache-key-names').split(/\s+/).filter(Boolean);
  const ignoredKeyNames = new Set(
    getInput('upstream-cache-key-ignore').split(/\s+/).filter(Boolean)
  );

  if (filterEnabled) {
    const rawKeyNames =
      explicitKeyNames.length > 0 ? explicitKeyNames : discoverUpstreamKeyNames();
    const keyNames = rawKeyNames.filter((name) => !ignoredKeyNames.has(name));

    if (rawKeyNames.length > 0) {
      if (keyNames.length > 0) {
        flags.push('--upstream-cache-filter');
        for (const name of keyNames) {
          flags.push('--upstream-cache-key-name', name);
        }
      }
    } else if (!ignoredKeyNames.has('cache.nixos.org-1')) {
      flags.push('--upstream-cache-filter');
    }
  } else {
    for (const name of explicitKeyNames) {
      flags.push('--upstream-cache-key-name', name);
    }
  }
  if (getInput('filter-drv-closures') === 'true') {
    flags.push('--filter-drv-closures');
  }
  if (getInput('no-closure') === 'true') {
    flags.push('--no-closure');
  }
  if (readOnly()) {
    flags.push('--read-only');
  }
  const waitManifestVersion = getInput('wait-manifest-version');
  if (waitManifestVersion && waitManifestVersion !== '0') {
    flags.push('--wait-manifest-version', waitManifestVersion);
  }
  return flags;
}

/** Start `hestia serve` detached so it outlives this action step. */
function startDaemon(hestiaBin, listen, socket, logFile) {
  const log = fs.openSync(logFile, 'a');
  const args = ['serve', '--listen', listen, '--socket', socket, ...serveFlags()];
  // GITHUB_TOKEN enables the daemon's upfront pack verification (needs
  // actions:read; without it the REST listing 403s and the daemon falls
  // back to lazy eviction detection). Spawn-env only: not exported to
  // later job steps.
  const env = { ...process.env }; // carries ACTIONS_RUNTIME_TOKEN / ACTIONS_RESULTS_URL
  const githubToken = getInput('github-token');
  if (githubToken && !env.GITHUB_TOKEN) {
    env.GITHUB_TOKEN = githubToken;
  }
  const daemon = spawn(hestiaBin, args, {
    detached: true,
    stdio: ['ignore', log, log],
    env,
  });
  // spawn failures (ENOEXEC from a wrong-arch binary, EACCES, ...) surface
  // as an async 'error' event; without a listener Node dies with an opaque
  // uncaught exception instead of an actionable message.
  daemon.on('error', (err) => fail(`failed to start hestia daemon: ${err}`));
  daemon.unref();
  console.log(`hestia-cache: daemon started (pid ${daemon.pid}, log ${logFile})`);
  return daemon.pid;
}

/** Poll /nix-cache-info until the substituter answers (max ~30s). */
async function waitForReadiness(listen, logFile, pid) {
  for (let attempt = 0; attempt < 60; attempt++) {
    // A dead daemon must fail here even if another process answers on the
    // same address (e.g. a daemon leaked by an earlier job).
    try {
      process.kill(pid, 0);
    } catch {
      console.error('--- hestia serve log ---');
      console.error(fs.readFileSync(logFile, 'utf8'));
      fail(`hestia daemon (pid ${pid}) exited during startup`);
    }
    try {
      const response = await fetch(`http://${listen}/nix-cache-info`);
      if (response.ok) {
        console.log(`hestia-cache: substituter ready at http://${listen}`);
        return;
      }
    } catch {
      // Not up yet.
    }
    await sleep(500);
  }
  console.error('--- hestia serve log ---');
  console.error(fs.readFileSync(logFile, 'utf8'));
  fail('hestia did not become ready within 30s');
}

// ---------------------------------------------------------------------------
// Main
// ---------------------------------------------------------------------------

async function main() {
  captureTokens();

  const binary = getInput('binary');
  const version = getInput('version');
  if (!binary && !version) {
    console.log(
      'hestia-cache: neither `binary` nor `version` input set; ' +
        'token capture only (no daemon started, nothing will be cached)'
    );
    return;
  }

  // Unique per invocation: a job can run this action more than once, and a
  // shared directory would overwrite the first daemon's binary and log.
  const tempDir = process.env.RUNNER_TEMP || '/tmp';
  fs.mkdirSync(tempDir, { recursive: true });
  const installDir = fs.mkdtempSync(path.join(tempDir, 'hestia-cache-'));
  const logFile = path.join(installDir, 'serve.log');

  // Like installDir, the defaults are unique per invocation: a fixed
  // address/socket would make a second invocation unlink the first
  // daemon's hook socket and die on the TCP bind conflict.
  const listen = getInput('listen') || `127.0.0.1:${await pickFreePort()}`;
  const socket = getInput('socket') || path.join(installDir, 'hook.sock');

  const hestiaBin = await installBinary(installDir);
  // Read-only: no post-build-hook, so nothing is registered (and chunked)
  // in the first place; --read-only additionally makes the daemon refuse
  // writes from other clients (hestia matrix, manual hooks, final drain).
  const hookShim = readOnly() ? null : writeHookShim(installDir, hestiaBin, socket);
  configureNix(installDir, listen, hookShim);
  const daemonPid = startDaemon(hestiaBin, listen, socket, logFile);
  await waitForReadiness(listen, logFile, daemonPid);

  // Environment variables for the user's later shell steps. When the action
  // runs more than once in a job, these point at the latest daemon.
  exportVariable('HESTIA_BIN', hestiaBin);
  exportVariable('HESTIA_SOCKET', socket);
  exportVariable('HESTIA_LISTEN', listen);
  exportVariable('HESTIA_DRAIN_TIMEOUT', getInput('drain-timeout') || '300');
  exportVariable('HESTIA_SERVE_LOG', logFile);
  fs.appendFileSync(process.env.GITHUB_PATH, `${installDir}\n`);

  // State for this invocation's own post step.
  saveState('bin', hestiaBin);
  saveState('socket', socket);
  saveState('serveLog', logFile);
  saveState('drainTimeout', getInput('drain-timeout') || '300');
  saveState('readOnly', readOnly() ? 'true' : '');
  saveState('daemonPid', String(daemonPid));
}

main().catch((error) => {
  fail(error.stack || String(error));
});
