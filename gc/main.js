// hestia-gc action, main entry point.
//
// Runs as a JS action so GitHub injects ACTIONS_RUNTIME_TOKEN and
// ACTIONS_RESULTS_URL directly, without needing the main hestia daemon.

'use strict';

const fs = require('fs');
const os = require('os');
const path = require('path');
const { spawnSync } = require('child_process');
const { getInput, installBinary, fail } = require('../action/main.js');

function gcFlags() {
  const flags = [];
  if (getInput('dry-run') === 'true') {
    flags.push('--dry-run');
  }
  for (const [input, flag] of [
    ['grace', '--grace'],
    ['push-ttl', '--push-ttl'],
    ['root-ttl', '--root-ttl'],
    ['touch-age', '--touch-age'],
  ]) {
    const value = getInput(input);
    if (value) {
      flags.push(flag, value);
    }
  }
  return flags;
}

async function main() {
  const installDir = fs.mkdtempSync(
    path.join(process.env.RUNNER_TEMP || os.tmpdir(), 'hestia-gc-')
  );
  const hestiaBin = await installBinary(installDir);
  const env = { ...process.env };
  const githubToken = getInput('github-token');
  if (githubToken) {
    env.GITHUB_TOKEN = githubToken;
  }

  const res = spawnSync(hestiaBin, ['gc', ...gcFlags()], {
    stdio: 'inherit',
    env,
  });
  if (res.error) {
    fail(`failed to run ${hestiaBin} gc: ${res.error.message}`);
  }
  if (res.status !== 0) {
    process.exit(res.status ?? 1);
  }
}

if (require.main === module) {
  main().catch((error) => {
    fail(error.stack || String(error));
  });
}
