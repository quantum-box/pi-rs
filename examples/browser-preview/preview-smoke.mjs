// Exercise the built site with a real worker and mocked model responses.
import http from 'node:http';
import { readFile, writeFile, mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { stopChild, waitForSocketOpen } from './smoke-lifecycle.mjs';

const dist = path.resolve(process.argv[2] || 'examples/browser-preview/dist');
const chrome = process.argv[3] || process.env.CHROME_BIN;
if (!chrome) throw Error('Provide the Chrome executable as the second argument or CHROME_BIN');
const requests = [];
const site = http.createServer(async (req, res) => {
  const pathname = new URL(req.url, 'http://localhost').pathname;
  requests.push(pathname);
  const file = path.resolve(dist, '.' + (pathname === '/' ? '/index.html' : pathname));
  if (!file.startsWith(dist + path.sep)) { res.writeHead(403).end(); return; }
  try {
    const body = await readFile(file);
    const type = {'.html':'text/html', '.js':'text/javascript', '.mjs':'text/javascript', '.wasm':'application/wasm', '.css':'text/css'}[path.extname(file)] || 'application/octet-stream';
    res.writeHead(200, {'content-type': type}).end(body);
  } catch { res.writeHead(404).end(); }
});
site.listen(0, '127.0.0.1'); await once(site, 'listening');
const profile = await mkdtemp(path.join(tmpdir(), 'pi-preview-smoke-'));
const imageBase64 = 'iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAIAAACQd1PeAAAADElEQVR4nGP4z8AAAAMBAQDJ/pLvAAAAAElFTkSuQmCC';
const imageFile = path.join(profile, 'prompt.png');
const renamedGif = path.join(profile, 'renamed.png');
const gifBase64 = 'R0lGODlhAQABAIAAAAAAAP///yH5BAEAAAAALAAAAAABAAEAAAIBRAA7';
const openAIRequests = [];
let child, socket;
try {
  await writeFile(imageFile, Buffer.from(imageBase64, 'base64'));
  await writeFile(renamedGif, Buffer.from(gifBase64, 'base64'));
  const args = ['--headless=new', '--disable-gpu', '--no-first-run', '--no-default-browser-check', `--user-data-dir=${profile}`, '--remote-debugging-port=0', 'about:blank'];
  if (process.env.PI_FETCH_CHROME_NO_SANDBOX === '1') args.unshift('--no-sandbox');
  child = spawn(chrome, args, {stdio:['ignore','ignore','pipe']});
  let stderr = '';
  const endpoint = await new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(Error('Chrome debugging endpoint timeout')), 10000);
    child.stderr.on('data', chunk => { stderr += chunk; const match = stderr.match(/DevTools listening on (ws:\/\/[^\s]+)/); if (match) { clearTimeout(timer); resolve(match[1]); } });
    child.on('exit', () => { clearTimeout(timer); reject(Error('Chrome exited: ' + stderr)); });
  });
  socket = new WebSocket(endpoint); await waitForSocketOpen(socket);
  let next = 0, workerAttached = false, stubbedModules = 0;
  const pending = new Map();
  const send = (method, params = {}, sessionId) => new Promise((resolve, reject) => {
    const id = ++next;
    const timer = setTimeout(() => { pending.delete(id); reject(Error(`Chrome command timed out: ${method}`)); }, 10000);
    pending.set(id, {resolve: result => { clearTimeout(timer); resolve(result); }, reject: error => { clearTimeout(timer); reject(error); }});
    socket.send(JSON.stringify({id, method, params, sessionId}));
  });
  let eventError;
  socket.addEventListener('message', event => {
    const msg = JSON.parse(event.data);
    if (msg.id && pending.has(msg.id)) {
      const p = pending.get(msg.id); pending.delete(msg.id);
      msg.error ? p.reject(Error(msg.error.message)) : p.resolve(msg.result);
    } else if (msg.method === 'Target.attachedToTarget' && msg.params.targetInfo.type === 'worker') {
      workerAttached = true;
      const id = msg.params.sessionId;
      send('Runtime.runIfWaitingForDebugger', {}, id).catch(error => { eventError = error; });
    } else if (msg.method === 'Fetch.requestPaused') {
      const request = msg.params.request;
      const url = request.url;
      if (url === 'https://api.openai.com/v1/responses') {
        try {
          const preflight = request.method === 'OPTIONS';
          if (!preflight) openAIRequests.push(JSON.parse(request.postData));
          const body = preflight ? '' : JSON.stringify({
            status:'completed',
            output:[{type:'message',role:'assistant',content:[{type:'output_text',text:'smoke image response'}]}],
          });
          send('Fetch.fulfillRequest', {
            requestId:msg.params.requestId,
            responseCode:preflight ? 204 : 200,
            responseHeaders:[
              {name:'Content-Type',value:'application/json'},
              {name:'Access-Control-Allow-Origin',value:'*'},
              {name:'Access-Control-Allow-Methods',value:'POST, OPTIONS'},
              {name:'Access-Control-Allow-Headers',value:'authorization, content-type'},
            ],
            body:Buffer.from(body).toString('base64'),
          }, msg.sessionId).catch(error => { eventError = error; });
        } catch (error) { eventError = error; }
        return;
      }
      // Substitute the external model runtimes while keeping the deployed worker.
      const source = url.startsWith('https://cdn.jsdelivr.net/')
        ? 'export const pipeline = () => { throw Error("unexpected pipeline"); };'
        : 'export async function CreateMLCEngine() { return {chat:{completions:{create:async () => ({choices:[{message:{content:"smoke model response"}}]})}}}; }';
      stubbedModules++;
      send('Fetch.fulfillRequest', {requestId:msg.params.requestId, responseCode:200, responseHeaders:[{name:'Content-Type',value:'text/javascript'},{name:'Access-Control-Allow-Origin',value:'*'}], body:Buffer.from(source).toString('base64')}, msg.sessionId).catch(error => { eventError = error; });
    }
  });
  const target = await send('Target.createTarget', {url:'about:blank'});
  const {sessionId} = await send('Target.attachToTarget', {targetId:target.targetId, flatten:true});
  await send('Fetch.enable', {patterns:[
    {urlPattern:'https://cdn.jsdelivr.net/*'},
    {urlPattern:'https://esm.run/*'},
    {urlPattern:'https://api.openai.com/v1/responses'},
  ]}, sessionId);
  await send('Target.setAutoAttach', {autoAttach:true, waitForDebuggerOnStart:true, flatten:true}, sessionId);
  await send('Page.navigate', {url:`http://127.0.0.1:${site.address().port}/`}, sessionId);
  const evaluate = async expression => {
    const result = await send('Runtime.evaluate', {expression, returnByValue:true, awaitPromise:true}, sessionId);
    if (result.exceptionDetails) throw Error(result.exceptionDetails.text);
    return result.result.value;
  };
  async function waitFor(expression, description) {
    const deadline = Date.now() + 20000;
    while (Date.now() < deadline) {
      if (eventError) throw eventError;
      if (await evaluate(expression)) return;
      await new Promise(resolve => setTimeout(resolve, 100));
    }
    throw Error(`Timed out waiting for ${description}: ${await evaluate('document.body?.innerText')}`);
  }
  await waitFor(`document.body?.innerText.includes('接続準備完了') && !document.querySelector('textarea')?.disabled`, 'preview initialization');
  const {root} = await send('DOM.getDocument', {}, sessionId);
  const {nodeId} = await send('DOM.querySelector', {nodeId:root.nodeId,selector:'input[type=file]'}, sessionId);
  await send('DOM.setFileInputFiles', {nodeId,files:[imageFile]}, sessionId);
  await waitFor(`document.querySelector('.draft-images img[alt="prompt.png"]')?.naturalWidth === 1`, 'selected image');
  await waitFor(`!document.querySelector('button[aria-label="送信"]')?.disabled`, 'enabled image-only send button');
  await evaluate(`document.querySelector('button[aria-label="送信"]').click()`);
  await waitFor(`document.body?.innerText.includes('OpenAI API キーを入力してください')`, 'missing key prompt');
  if (openAIRequests.length !== 0 || !await evaluate(`!!document.querySelector('.draft-images img')`)) {
    throw Error('Image draft was sent or cleared before credentials were entered');
  }
  await evaluate(`(() => {
    const input = document.querySelector('input[type=password]');
    Object.getOwnPropertyDescriptor(HTMLInputElement.prototype, 'value').set.call(input, 'test-key');
    input.dispatchEvent(new Event('input', {bubbles:true}));
  })()`);
  await evaluate(`(() => {
    const originalFetch = window.fetch;
    let release;
    const gate = new Promise(resolve => { release = resolve; });
    window.fetch = function (url, ...options) {
      if (typeof url !== 'string' || !url.startsWith('blob:')) return originalFetch.call(window, url, ...options);
      return gate.then(() => originalFetch.call(window, url, ...options));
    };
    globalThis.releaseAttachmentConversion = () => {
      window.fetch = originalFetch;
      release();
    };
    document.querySelector('button[aria-label="送信"]').click();
  })()`);
  await waitFor(`[
    document.querySelector('.draft-image button'),
    document.querySelector('button[aria-label="画像を添付"]'),
    document.querySelector('textarea'),
    document.querySelector('.settings select'),
    document.querySelector('button[aria-label="送信"]'),
  ].every(control => control?.disabled)`, 'composer controls locked during attachment conversion');
  await evaluate(`(() => {
    document.querySelector('.draft-image button').click();
    const transfer = new DataTransfer();
    transfer.items.add(new File(['another file'], 'late.png', {type:'image/png'}));
    document.querySelector('.composer form').dispatchEvent(new DragEvent('drop', {bubbles:true,dataTransfer:transfer}));
  })()`);
  const preparedImages = await evaluate(`Array.from(document.querySelectorAll('.draft-images img'), image => image.alt)`);
  if (openAIRequests.length !== 0 || String(preparedImages) !== 'prompt.png') {
    throw Error('Pending conversion changed the outgoing attachments');
  }
  await evaluate('globalThis.releaseAttachmentConversion()');
  await waitFor(`document.body?.innerText.includes('smoke image response') && !document.querySelector('.draft-images img')`, 'mock OpenAI image response');
  if (openAIRequests.length !== 1) throw Error(`Expected one OpenAI request, received ${openAIRequests.length}`);
  const userInput = openAIRequests[0].input.filter(message => message.role === 'user');
  const image = userInput[0]?.content[0];
  if (userInput.length !== 1 || userInput[0].content.length !== 1 ||
      image.type !== 'input_image' || image.image_url !== `data:image/png;base64,${imageBase64}`) {
    throw Error('OpenAI did not receive the selected image as an image-only prompt');
  }
  const journalBeforeGif = await evaluate(`localStorage.getItem('pi-rs:session:openai-preview-v1')`);
  await send('DOM.setFileInputFiles', {nodeId,files:[renamedGif]}, sessionId);
  await waitFor(`!!document.querySelector('.draft-images img[alt="renamed.png"]')`, 'mislabeled GIF selected');
  await evaluate(`document.querySelector('button[aria-label="送信"]').click()`);
  await waitFor(`document.body?.innerText.includes('添付画像を読み込めません')`, 'mislabeled GIF rejected');
  if (openAIRequests.length !== 1 || await evaluate(`localStorage.getItem('pi-rs:session:openai-preview-v1')`) !== journalBeforeGif) {
    throw Error('Mislabeled GIF reached the gateway or session journal');
  }
  await send('Page.reload', {}, sessionId);
  await waitFor(`!document.querySelector('textarea')?.disabled && document.querySelector('.message-images img')?.naturalWidth === 1`, 'image restored from session history');

  await evaluate(`(async () => {
    const {BrowserSession} = await import('/pkg/pi_rs_browser_sdk.js');
    const close = BrowserSession.prototype.close;
    let release;
    const gate = new Promise(resolve => { release = resolve; });
    const transition = { closeCalls: 0, release };
    globalThis.previewTransition = transition;
    BrowserSession.prototype.close = async function () {
      transition.closeCalls++;
      await gate;
      return close.call(this);
    };
    const select = document.querySelector('.settings select');
    const choose = value => {
      select.value = value;
      select.dispatchEvent(new Event('change', {bubbles:true}));
    };
    choose('browser');
    document.querySelector('.chat-heading .ghost-button').click();
    choose('ollama');
  })()`);
  await waitFor(`document.querySelector('.settings select').disabled && document.querySelector('.chat-heading .ghost-button').disabled`, 'disabled connection controls during switch');
  if (await evaluate('globalThis.previewTransition.closeCalls') !== 1) throw Error('Sessions closed concurrently during provider switch');
  await evaluate('globalThis.previewTransition.release()');
  await waitFor(`document.body?.innerText.includes('Qwen3 1.7B') && !document.querySelector('textarea')?.disabled`, 'browser session');
  if (await evaluate('document.querySelector(".settings select").value') !== 'browser') throw Error('Provider selector disagrees with the open session');
  if (await evaluate(`!!document.querySelector('button[aria-label="画像を添付"]')`)) throw Error('Browser-local model exposes image attachment');
  await evaluate(`(() => { const input = document.querySelector('textarea'); Object.getOwnPropertyDescriptor(HTMLTextAreaElement.prototype, 'value').set.call(input, 'smoke test'); input.dispatchEvent(new Event('input', {bubbles:true})); })()`);
  await waitFor(`!document.querySelector('button[aria-label="送信"]')?.disabled`, 'enabled send button');
  await evaluate(`document.querySelector('button[aria-label="送信"]').click()`);
  await waitFor(`document.body?.innerText.includes('smoke model response')`, 'worker response in preview');
  const directStatus = await evaluate(`fetch(new Request('/demo-gateway')).then(response => response.status)`);
  if (directStatus !== 404 || !requests.includes('/demo-gateway')) throw Error('Preview intercepted a request outside its session');
  for (const name of ['/', '/pkg/pi_rs_browser_sdk.js', '/pkg/pi_rs_browser_sdk_bg.wasm', '/browser-model-worker.mjs']) {
    if (!requests.includes(name)) throw Error(`Preview did not request ${name}`);
  }
  if (!workerAttached || stubbedModules !== 2) throw Error(`Worker or model imports missing: ${workerAttached}, ${stubbedModules}`);
  console.log('preview smoke passed (HTML, WASM initialization, browser session, worker, OpenAI image prompt and restored image)');
} finally {
  socket?.close();
  try { await stopChild(child); }
  finally {
    site.closeAllConnections(); site.close();
    await rm(profile, {recursive:true, force:true});
  }
}
