'use strict';

const assert = require('node:assert/strict');
const test = require('node:test');
const { spawn } = require('node:child_process');
const fs = require('node:fs');
const http = require('node:http');
const os = require('node:os');
const path = require('node:path');
const { once } = require('node:events');

const cdmqDir = path.resolve(__dirname, '..');

async function getPort() {
  const server = http.createServer();
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  const port = server.address().port;
  await new Promise((resolve) => server.close(resolve));
  return port;
}

async function startOpenSearch(t, onRequest) {
  const server = http.createServer((req, res) => {
    if (req.url.startsWith('/_cat/indices')) {
      req.resume();
      res.setHeader('Content-Type', 'application/json');
      res.end(JSON.stringify([{ index: 'cdm-v10dev-run' }]));
      return;
    }
    onRequest(req, res);
  });
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(
    () =>
      new Promise((resolve) => {
        server.closeAllConnections();
        server.close(resolve);
      })
  );
  return server.address().port;
}

async function startCdmServer(t, openSearchPort) {
  const port = await getPort();
  const logDir = fs.mkdtempSync(path.join(os.tmpdir(), 'cdm-server-log-'));
  const child = spawn(
    process.execPath,
    ['server.js', '--host', '127.0.0.1:' + openSearchPort, '--userpass', 'user:password'],
    {
      cwd: cdmqDir,
      env: { ...process.env, CDM_LOG_DIR: logDir, PORT: String(port) },
      stdio: ['ignore', 'pipe', 'pipe']
    }
  );
  child.stdout.resume();
  child.stderr.resume();

  const baseUrl = 'http://127.0.0.1:' + port;
  const deadline = Date.now() + 15000;
  let healthy = false;
  while (Date.now() < deadline) {
    try {
      const response = await fetch(baseUrl + '/health');
      if (response.ok) {
        healthy = true;
        break;
      }
    } catch (error) {
      // The server retries nothing during startup, so polling avoids a fixed sleep.
    }
    await new Promise((resolve) => setTimeout(resolve, 100));
  }
  assert.ok(healthy, 'CDM server did not become healthy');

  t.after(async () => {
    if (child.exitCode === null) child.kill('SIGTERM');
    await once(child, 'exit');
    child.stdout.destroy();
    child.stderr.destroy();
    fs.rmSync(logDir, { recursive: true, force: true });
  });

  return { baseUrl, logDir };
}

async function postMetricData(baseUrl) {
  const response = await fetch(baseUrl + '/api/v1/metric-data', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({
      run: 'sanitization-run',
      source: 'procstat',
      type: 'interrupts-sec',
      begin: 0,
      end: 1000
    })
  });
  return { status: response.status, body: await response.json() };
}

async function waitForLog(logDir, text) {
  const logPath = path.join(logDir, 'cdm-server.log');
  const deadline = Date.now() + 5000;
  while (Date.now() < deadline) {
    if (fs.existsSync(logPath) && fs.readFileSync(logPath, 'utf8').includes(text)) return;
    await new Promise((resolve) => setTimeout(resolve, 50));
  }
  assert.fail('Expected server log to contain: ' + text);
}

test('metric-data API sanitizes non-JSON upstream response bodies', async (t) => {
  const openSearchPort = await startOpenSearch(t, (req, res) => {
    req.resume();
    res.writeHead(503, { 'Content-Type': 'text/plain' });
    res.end('SECRET raw upstream body');
  });
  const { baseUrl, logDir } = await startCdmServer(t, openSearchPort);
  const result = await postMetricData(baseUrl);
  const responseText = JSON.stringify(result.body);

  assert.equal(result.status, 503);
  assert.equal(result.body.error, 'OpenSearch request failed with HTTP status 503');
  assert.equal(result.body.details.outerStatus, 503);
  assert.equal(result.body.details.body, undefined);
  assert.equal(responseText.includes('SECRET raw upstream body'), false);
  await waitForLog(logDir, 'SECRET raw upstream body');
});

test('metric-data API sanitizes rejected transport request URLs', async (t) => {
  const openSearchPort = await startOpenSearch(t, (req) => {
    req.resume();
    req.socket.destroy();
  });
  const { baseUrl, logDir } = await startCdmServer(t, openSearchPort);
  const result = await postMetricData(baseUrl);
  const responseText = JSON.stringify(result.body);
  const internalUrl = '127.0.0.1:' + openSearchPort;

  assert.equal(result.status, 502);
  assert.equal(result.body.error, 'OpenSearch request failed');
  assert.equal(result.body.details.url, undefined);
  assert.equal(responseText.includes(internalUrl), false);
  await waitForLog(logDir, internalUrl);
});
