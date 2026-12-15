// Run with: node browser-fetch.cjs <wasm-bindgen web output dir> <Chrome executable | --manual>
const http = require('node:http');
const fs = require('node:fs');
const path = require('node:path');
const os = require('node:os');
const { spawn } = require('node:child_process');
const { once } = require('node:events');
(async () => {
  const dir = process.argv[2];
  const chrome = process.argv[3];
  if (!dir || !chrome) throw Error('expected bindings directory and Chrome path or --manual');
  const manual = chrome === '--manual';
  const outcome = Promise.withResolvers();
  let redirects = 0;
  let cookieSeen = false;
  let sameOriginCookieSeen = false;
  const api = http.createServer((req, res) => {
    if (req.url !== '/no-cors') {
      res.setHeader('Access-Control-Allow-Origin', '*');
      res.setHeader('Access-Control-Allow-Headers', 'authorization,content-type');
      res.setHeader('Access-Control-Allow-Methods', 'POST,OPTIONS');
    }
    if (req.method === 'OPTIONS') { res.writeHead(204).end(); return; }
    if (req.url === '/redirect') { res.writeHead(302, { Location: '/redirect-target' }).end(); return; }
    if (req.url === '/redirect-target') { redirects++; res.end(); return; }
    if (req.url === '/ok' && req.headers.cookie) cookieSeen = true;
    if (req.url === '/slow-read') {
      // A browser can buffer an untyped response until EOF to determine its type.
      // Flush one byte and keep the next read pending until the client aborts.
      res.writeHead(200, {'content-type': 'application/octet-stream'});
      res.write('a');
      return;
    }
    if (req.url === '/wait') { setTimeout(() => res.end('late'), 1000); return; }
    if (req.url === '/fail') { res.writeHead(403).end('private body'); return; }
    res.writeHead(200); res.write('a'); setTimeout(() => res.end('b'), 30);
  });
  api.listen(0, '127.0.0.1'); await once(api, 'listening');
  const origin = `http://127.0.0.1:${api.address().port}`;
  const html = `<!doctype html><body>RUNNING<script type="module">
import init, {BrowserFetch} from '/pkg/pi_rs_browser_fetch.js';
const assert = (x, msg) => { if (!x) throw Error(msg); };
const reject = async (p, part) => { try { await p; throw Error('unexpected success'); } catch(e) { assert(String(e).includes(part), String(e)); } };
try {
  document.cookie = 'pi_fetch_test=secret; SameSite=Lax';
  assert(document.cookie.includes('pi_fetch_test=secret'), 'cookie setup');
  await init(); const base = ${JSON.stringify(origin)};
  const same = new BrowserFetch(location.origin + '/same', '', {}); await same.open(); await same.read(); same.free();
  const request = new BrowserFetch(base + '/ok', '{}', {authorization:'Bearer private'});
  assert(await request.open() === 200, 'status'); let out = ''; for (;;) { const b = await request.read(); if (b === undefined) break; out += new TextDecoder().decode(b); }
  assert(out === 'ab', 'stream'); request.free();
  const cors = new BrowserFetch(base + '/no-cors', '', {}); await reject(cors.open(), 'fetch failed'); cors.free();
  const redirect = new BrowserFetch(base + '/redirect', '', {authorization:'Bearer private'}); await reject(redirect.open(), 'fetch failed'); redirect.free();
  const fail = new BrowserFetch(base + '/fail', '', {}); await reject(fail.open(), 'HTTP status 403'); fail.free();
  const reading = new BrowserFetch(base + '/slow-read', '', {});
  await reading.open();
  const first = await reading.read();
  assert(new TextDecoder().decode(first) === 'a', 'missing initial stream byte');
  const next = reading.read();
  setTimeout(() => reading.cancel(), 20);
  await reject(next, 'cancelled');
  reading.free();
  const slow = new BrowserFetch(base + '/wait', '', {}); const p = slow.open(); setTimeout(() => slow.cancel(), 20); await reject(p, 'cancelled'); slow.free();
  document.body.textContent = 'PASS';
} catch(e) { document.body.textContent = 'FAIL ' + String(e) + ' ' + (e.stack || ''); }
await fetch('/outcome', {method:'POST', body:document.body.textContent});
</script></body>`;
  const site = http.createServer((req, res) => {
    if (req.method === 'POST' && req.url === '/outcome') {
      if (req.headers.origin !== siteOrigin) { res.writeHead(403).end(); return; }
      let result = '';
      req.setEncoding('utf8');
      req.on('data', chunk => {
        result += chunk;
        if (result.length > 65536) req.destroy();
      });
      req.on('end', () => res.writeHead(204).end(() => outcome.resolve(result)));
      return;
    }
    if (req.url === '/same') { sameOriginCookieSeen = !!req.headers.cookie; res.end('ok'); return; }
    if (req.url === '/') { res.setHeader('content-type', 'text/html'); res.end(html); return; }
    const name = path.basename(req.url);
    if (!['pi_rs_browser_fetch.js', 'pi_rs_browser_fetch_bg.wasm'].includes(name)) { res.writeHead(404).end(); return; }
    res.setHeader('content-type', name.endsWith('.wasm') ? 'application/wasm' : 'text/javascript');
    res.end(fs.readFileSync(path.join(dir, name)));
  });
  site.listen(0, '127.0.0.1'); await once(site, 'listening');
  const siteOrigin = `http://127.0.0.1:${site.address().port}`;
  const profile = manual ? null : fs.mkdtempSync(path.join(os.tmpdir(), 'pi-browser-fetch-'));
  let child, closed, timer;
  let stderr = '';
  try {
    if (manual) {
      console.log(`Open the Fetch test in your browser: ${siteOrigin}/`);
    } else {
      const args = ['--headless=new', '--disable-gpu', '--no-first-run', '--no-default-browser-check', `--user-data-dir=${profile}`, siteOrigin + '/'];
      // GitHub-hosted Ubuntu runners cannot create Chrome's user namespace sandbox.
      if (process.env.PI_FETCH_CHROME_NO_SANDBOX === '1') args.unshift('--no-sandbox');
      child = spawn(chrome, args, {stdio:['ignore','ignore','pipe']});
      child.stderr.setEncoding('utf8');
      child.stderr.on('data', chunk => { stderr = (stderr + chunk).slice(-4096); });
      closed = new Promise(resolve => child.once('close', resolve));
      child.once('error', outcome.reject);
      child.once('exit', () => outcome.reject(Error('Chrome exited: ' + stderr)));
    }
    timer = setTimeout(() => outcome.reject(Error('No Fetch test result: ' + stderr)), manual ? 120000 : 30000);
    const text = await outcome.promise;
    if (text !== 'PASS' || redirects !== 0 || cookieSeen || sameOriginCookieSeen) {
      throw Error(`browser failed: ${text} redirects=${redirects} cookieSeen=${cookieSeen} sameOriginCookieSeen=${sameOriginCookieSeen}`);
    }
    console.log(`browser-fetch ${manual ? 'manual-browser' : 'Chrome'} integration passed (including CORS)`);
  } finally {
    clearTimeout(timer);
    if (child) {
      const killTimer = setTimeout(() => child.kill('SIGKILL'), 2000);
      child.kill('SIGTERM');
      try { await closed; } finally { clearTimeout(killTimer); }
    }
    api.closeAllConnections();
    site.closeAllConnections();
    api.close();
    site.close();
    if (profile) fs.rmSync(profile, {recursive:true, force:true});
  }
})().catch(e => { console.error(e); process.exitCode = 1; });
