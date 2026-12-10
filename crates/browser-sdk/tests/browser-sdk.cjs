// Run with: node browser-sdk.cjs <wasm-bindgen web output dir> <Chrome executable | --manual>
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
  const requests = [];
  let aborted = false;
  let resumeRequests = 0;
  const api = http.createServer((req, res) => {
    res.setHeader('Access-Control-Allow-Origin', '*');
    res.setHeader('Access-Control-Allow-Headers', 'authorization,content-type');
    res.setHeader('Access-Control-Allow-Methods', 'POST,OPTIONS');
    if (req.method === 'OPTIONS') { res.writeHead(204).end(); return; }
    let body = ''; req.on('data', b => body += b); req.on('end', () => {
      const request = JSON.parse(body); request._auth = req.headers.authorization; requests.push(request);
      const last = request.messages.filter(m => m.role === 'user').at(-1)?.content;
      if (last === 'test tool') { const tool = request.messages.find(m => m.role === 'tool'); res.end(JSON.stringify(tool ? {text:'result ' + tool.content} : {text:'',calls:[{id:'call-1',name:'add_numbers',arguments:'{\"a\":2,\"b\":3}'}]})); }
      else if (last === 'resume me' && ++resumeRequests === 1) { setTimeout(() => { if (!res.destroyed) res.end(JSON.stringify({text:'too late'})); }, 5000); }
      else if (last === 'resume me') { res.end(JSON.stringify({text:'resumed'})); }
      else if (last === 'malformed') { res.end('{}'); }
      else if (last === 'fail me') { res.writeHead(403).end('private'); }
      else if (last === 'cancel me' || last === 'timeout me') {
        res.on('close', () => { if (!res.writableEnded) aborted = true; });
        setTimeout(() => { if (!res.destroyed) res.end(JSON.stringify({text:'too late'})); }, 3000);
      } else {
        res.setHeader('content-type', 'application/json');
        res.end(JSON.stringify({text: last === 'first' ? 'answer one' : 'answer two'}));
      }
    });
  });
  api.listen(0, '127.0.0.1'); await once(api, 'listening');
  const origin = `http://127.0.0.1:${api.address().port}`;
  const html = `<!doctype html><body>RUNNING<script type="module">
import init, {BrowserSession} from '/pkg/pi_rs_browser_sdk.js';
const assert = (x, msg) => { if (!x) throw Error(msg); };
const report = async result => {
  document.body.textContent = result;
  await fetch('/outcome', { method: 'POST', body: result });
};
const reject = async (p, part) => { let err; try { await p; } catch(e) { err = e; } assert(err && String(err).includes(part), String(err)); };
try {
  await init(); const base = ${JSON.stringify(origin)};
  if (sessionStorage.getItem('reloaded') === 'resuming') {
    let resumed; const deadline = Date.now() + 3000;
    while (Date.now() < deadline) {
      try { resumed = await BrowserSession.open('crash', base + '/gateway', 'test-model', 'secret', 1500); break; }
      catch (e) { if (!String(e).includes('already open')) throw e; await new Promise(r => setTimeout(r, 20)); }
    }
    assert(resumed, 'crashed session lock released');
    assert(await resumed.resume() === 'resumed', 'interrupted run did not resume');
    assert(JSON.parse(resumed.messages()).some(m => m.content === 'resumed'), 'resumed answer not stored');
    await resumed.close(); resumed.free();
    await report('PASS');
  } else if (sessionStorage.getItem('reloaded')) {
    const restored = await BrowserSession.open('test', base + '/gateway', 'test-model', 'secret', 1500);
    assert(JSON.parse(restored.messages()).some(m => m.content === 'after timeout'), 'restored after page reload');
    await restored.close(); restored.free();
    const crash = await BrowserSession.open('crash', base + '/gateway', 'test-model', 'secret', 1500);
    crash.prompt('resume me').catch(() => {});
    while (!(await (await fetch('/resume-started')).json())) await new Promise(r => setTimeout(r, 20));
    sessionStorage.setItem('reloaded', 'resuming');
    location.reload();
  } else {
  const originalSetItem = Storage.prototype.setItem;
  Storage.prototype.setItem = function() { throw new DOMException('quota', 'QuotaExceededError'); };
  try { await reject(BrowserSession.open('quota', base + '/gateway', 'test-model', '', 1500), 'storage write failed'); }
  finally { Storage.prototype.setItem = originalSetItem; }
  const quota = await BrowserSession.open('quota', base + '/gateway', 'test-model', '', 1500); await quota.close(); quota.free();
  localStorage.setItem('pi-rs:session:bad', 'invalid');
  await reject(BrowserSession.open('bad', base + '/gateway', 'test-model', '', 1500), 'expected value');
  localStorage.removeItem('pi-rs:session:bad');
  let recovered = await BrowserSession.open('bad', base + '/gateway', 'test-model', '', 1500); await recovered.close(); recovered.free();
  let session = await BrowserSession.open('test', base + '/gateway', 'test-model', 'secret', 1500);
  await reject(BrowserSession.open('test', base + '/gateway', 'test-model', '', 1500), 'already open');
  const frame = document.createElement('iframe'); frame.src = '/contend'; document.body.append(frame);
  const lockResult = await new Promise(resolve => {
    function onMessage(event) { if (event.source === frame.contentWindow) { window.removeEventListener('message', onMessage); resolve(event.data); } }
    window.addEventListener('message', onMessage);
  });
  frame.remove(); assert(lockResult === 'locked', 'other browser context acquired session');
  assert(await session.prompt('first') === 'answer one', 'first answer');
  let messages = JSON.parse(session.messages());
  assert(messages.some(m => m.content === 'first') && messages.some(m => m.content === 'answer one'), 'saved messages');
  assert(!localStorage.getItem('pi-rs:session:test').includes('secret'), 'token persisted in session');
  await session.close(); session.free();
  session = await BrowserSession.open('test', base + '/gateway', 'test-model', 'secret', 1500);
  messages = JSON.parse(session.messages());
  assert(messages.some(m => m.content === 'first') && messages.some(m => m.content === 'answer one'), 'restored messages');
  assert(await session.prompt('second') === 'answer two', 'second answer');
  const immediate = session.prompt('never sent'); session.cancel();
  await reject(immediate, 'cancel');
  const pending = session.prompt('cancel me');
  while (!(await (await fetch('/cancel-started')).json())) await new Promise(r => setTimeout(r, 20));
  await reject(session.close(), 'busy');
  session.cancel();
  await reject(pending, 'cancel');
  assert(await session.prompt('after cancel') === 'answer two', 'run after cancel');
  await reject(session.prompt('timeout me'), 'timed out');
  assert(await session.prompt('after timeout') === 'answer two', 'run after timeout');
  await reject(session.prompt('malformed'), 'gateway response has no text or tool calls');
  await reject(session.prompt('fail me'), 'gateway request failed');
  assert(await session.prompt('after failure') === 'answer two', 'run after gateway failure');
  const doomed = session.prompt('cancel me');
  await new Promise(r => setTimeout(r, 30));
  session.free();
  await reject(doomed, 'cancel');
  session = null;
  const lockDeadline = Date.now() + 3000;
  while (Date.now() < lockDeadline) {
    try { session = await BrowserSession.open('test', base + '/gateway', 'test-model', 'secret', 1500); break; }
    catch (e) { if (!String(e).includes('already open')) throw e; await new Promise(r => setTimeout(r, 20)); }
  }
  assert(session !== null, 'lock released after free');
  await Promise.all([session.close(), session.close()]); session.free();
  const toolSession = await BrowserSession.open_demo('tool', base + '/gateway', 'browser-qwen', 'secret', 5000);
  assert(await toolSession.prompt('test tool') === 'result 5', 'tool execution result');
  assert(JSON.parse(toolSession.messages()).some(m => m.role === 'tool' && m.content === '5'), 'tool result saved');
  await toolSession.close(); toolSession.free();
  sessionStorage.setItem('reloaded', 'yes');
  location.reload();
  }
} catch(e) { await report('FAIL ' + String(e) + ' ' + (e.stack || '')); }
</script></body>`;
  const site = http.createServer((req, res) => {
    if (req.method === 'POST' && req.url === '/outcome') {
      let result = '';
      req.setEncoding('utf8');
      req.on('data', chunk => {
        result += chunk;
        if (result.length > 65536) req.destroy();
      });
      req.on('end', () => {
        res.writeHead(204).end(() => outcome.resolve(result));
      });
      return;
    }
    if (req.url === '/contend') {
      res.setHeader('content-type', 'text/html');
      res.end(`<!doctype html><script type="module">import init,{BrowserSession} from '/pkg/pi_rs_browser_sdk.js'; try { await init(); const session = await BrowserSession.open('test', ${JSON.stringify(origin)} + '/gateway', 'test-model', '', 1500); await session.close(); session.free(); parent.postMessage('unexpected', location.origin); } catch (e) { parent.postMessage(String(e).includes('already open') ? 'locked' : String(e), location.origin); }</script>`);
      return;
    }
    if (req.url === '/resume-started') { res.setHeader('content-type', 'application/json'); res.end(JSON.stringify(resumeRequests > 0)); return; }
    if (req.url === '/cancel-started') { res.setHeader('content-type', 'application/json'); res.end(JSON.stringify(requests.some(r => r.messages.some(m => m.content === 'cancel me')))); return; }
    if (req.url === '/') { res.setHeader('content-type', 'text/html'); res.end(html); return; }
    const name = path.basename(req.url);
    const file = req.url.includes('/snippets/') ? path.join(dir, req.url.slice('/pkg/'.length)) : path.join(dir, name);
    if (!['pi_rs_browser_sdk.js', 'pi_rs_browser_sdk_bg.wasm', 'inline0.js'].includes(name)) { res.writeHead(404).end(); return; }
    res.setHeader('content-type', name.endsWith('.wasm') ? 'application/wasm' : 'text/javascript');
    res.end(fs.readFileSync(file));
  });
  site.listen(0, '127.0.0.1'); await once(site, 'listening');
  const siteUrl = `http://127.0.0.1:${site.address().port}/`;
  const profile = manual ? null : fs.mkdtempSync(path.join(os.tmpdir(), 'pi-browser-sdk-'));
  let child;
  let childClosed;
  let timer;
  let stderr = '';
  try {
    if (manual) {
      console.log(`Open the SDK test in your browser: ${siteUrl}`);
    } else {
      const args = ['--headless=new', '--disable-gpu', '--no-first-run', '--no-default-browser-check', `--user-data-dir=${profile}`, siteUrl];
      // GitHub-hosted Ubuntu runners cannot create Chrome's user namespace sandbox.
      if (process.env.PI_FETCH_CHROME_NO_SANDBOX === '1') args.unshift('--no-sandbox');
      child = spawn(chrome, args, {stdio:['ignore', 'ignore', 'pipe']});
      child.stderr.setEncoding('utf8');
      child.stderr.on('data', chunk => { stderr = (stderr + chunk).slice(-4096); });
      childClosed = new Promise(resolve => child.once('close', resolve));
      child.once('error', outcome.reject);
      child.once('exit', (code, signal) => outcome.reject(Error(`Chrome exited: ${code ?? signal}\n${stderr}`)));
    }
    const timeout = manual ? 120000 : 45000;
    timer = setTimeout(() => outcome.reject(Error(`browser test did not report a result\n${stderr}`)), timeout);
    const result = await outcome.promise;
    if (result !== 'PASS') throw Error(`browser failed: ${result}`);
    if (requests.some(r => r.messages.some(m => m.content === 'never sent'))) throw Error('pre-start cancellation dispatched a request');
    if (resumeRequests !== 2) throw Error('interrupted request was not resumed exactly once');
    if (requests.some(r => r._auth !== 'Bearer secret')) throw Error('gateway authorization header missing');
    if (requests.length < 4 || !requests[1].messages.some(m => m.content === 'first') || !requests[1].messages.some(m => m.content === 'answer one')) throw Error('restored context was not sent to gateway');
    if (!aborted) throw Error('cancel did not abort network request');
    console.log(`browser SDK ${manual ? 'manual-browser' : 'Chrome'} integration passed (restore, lock, cancellation and Fetch)`);
  } finally {
    clearTimeout(timer);
    if (child) {
      const killTimer = setTimeout(() => child.kill('SIGKILL'), 2000);
      child.kill('SIGTERM');
      try {
        await childClosed;
      } finally {
        clearTimeout(killTimer);
      }
    }
    api.closeAllConnections();
    site.closeAllConnections();
    api.close();
    site.close();
    if (profile) {
      await fs.promises.rm(profile, {recursive:true, force:true, maxRetries:5, retryDelay:100});
    }
  }
})().catch(e => { console.error(e); process.exitCode = 1; });
