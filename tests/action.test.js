// Installs a release binary from a fake GitHub that misbehaves as scripted.

'use strict';

const assert = require('node:assert');
const { spawn } = require('node:child_process');
const crypto = require('node:crypto');
const fs = require('node:fs');
const http = require('node:http');
const os = require('node:os');
const path = require('node:path');
const { test } = require('node:test');

const BINARY = Buffer.from('fake hestia binary');
const DIGEST = crypto.createHash('sha256').update(BINARY).digest('hex');

/** Drop the connection before answering. */
const drop = (res) => res.destroy();
/** Drop the connection in the middle of the body. */
const truncate = (res) => {
  res.writeHead(200, { 'Content-Length': 1000 });
  res.write('partial', () => res.destroy());
};
const status = (code) => (res) => res.writeHead(code).end();
const json = (value) => (res) => res.end(JSON.stringify(value));

/**
 * Run installBinary in a child process, because it exits on failure. Each
 * endpoint answers with its next scripted reply and repeats the last one.
 */
async function install(t, script) {
  const replies = {
    releases: [json([{ tag_name: 'v1.0.0' }])],
    download: [(res) => res.end(BINARY)],
    attestations: [json({ attestations: [{}] })],
    ...script,
  };
  const requests = { releases: 0, download: 0, attestations: 0 };
  const server = http.createServer((req, res) => {
    const endpoint = req.url.includes(`/attestations/sha256:${DIGEST}`)
      ? 'attestations'
      : req.url.includes('/releases/download/v1.0.0/')
        ? 'download'
        : 'releases';
    const reply = replies[endpoint][requests[endpoint]] || replies[endpoint].at(-1);
    requests[endpoint]++;
    reply(res);
  });
  await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'hestia-action-test-'));
  t.after(() => {
    server.close();
    fs.rmSync(dir, { recursive: true });
  });

  const base = `http://127.0.0.1:${server.address().port}`;
  const main = path.join(__dirname, '..', 'action', 'main.js');
  const child = spawn(
    process.execPath,
    ['-e', 'require(process.argv[1]).installBinary(process.argv[2])', main, dir],
    {
      env: {
        ...process.env,
        GITHUB_API_URL: base,
        GITHUB_SERVER_URL: base,
        GITHUB_ACTION_REPOSITORY: 'Mic92/hestia',
        INPUT_BINARY: '',
        INPUT_VERSION: 'latest',
      },
    }
  );
  let stderr = '';
  child.stderr.on('data', (chunk) => (stderr += chunk));
  const code = await new Promise((resolve) => child.on('close', resolve));
  const target = path.join(dir, 'hestia');
  const installed = fs.existsSync(target) ? fs.readFileSync(target) : null;
  return { code, stderr, requests, installed };
}

test('install survives transient failures of every request', async (t) => {
  const result = await install(t, {
    releases: [status(429), json([{ tag_name: 'v1.0.0' }])],
    download: [truncate, (res) => res.end(BINARY)],
    attestations: [status(502), drop, json({ attestations: [{}] })],
  });
  assert.strictEqual(result.code, 0, result.stderr);
  assert.deepStrictEqual(result.installed, BINARY);
  assert.deepStrictEqual(result.requests, { releases: 2, download: 2, attestations: 3 });
});

test('a lasting outage never installs an unverified binary', async (t) => {
  const result = await install(t, { attestations: [status(502)] });
  assert.strictEqual(result.code, 1);
  assert.match(result.stderr, /attestation lookup failed: HTTP 502/);
  assert.strictEqual(result.installed, null);
  assert.strictEqual(result.requests.attestations, 4);
});

for (const [name, reply] of [
  ['a missing attestation', status(404)],
  ['an empty attestation list', json({ attestations: [] })],
]) {
  test(`${name} is refused without a retry`, async (t) => {
    const result = await install(t, { attestations: [reply] });
    assert.strictEqual(result.code, 1);
    assert.strictEqual(result.installed, null);
    assert.strictEqual(result.requests.attestations, 1);
  });
}
