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
  const promptImages = [
    { data: 'iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAIAAACQd1PeAAAADElEQVR4nGP4z8AAAAMBAQDJ/pLvAAAAAElFTkSuQmCC', mimeType: 'image/png' },
    { data: 'R0lGODlhAQABAIAAAAAAAP///yH5BAEAAAAALAAAAAABAAEAAAIBRAA7', mimeType: 'image/gif' },
  ];
  let aborted = false;
  let resumeRequests = 0;
  let finishStream;
  let streamAborted = false;
  const summaryRequests = [];
  let summaryAborted = false;
  const api = http.createServer((req, res) => {
    res.setHeader('Access-Control-Allow-Origin', '*');
    res.setHeader('Access-Control-Allow-Headers', 'authorization,content-type');
    res.setHeader('Access-Control-Allow-Methods', 'POST,OPTIONS');
    if (req.method === 'OPTIONS') { res.writeHead(204).end(); return; }
    let body = ''; req.on('data', b => body += b); req.on('end', () => {
      const request = JSON.parse(body); request._auth = req.headers.authorization; requests.push(request);
      const user = request.messages.filter(m => ['user', 'user_with_images'].includes(m.role)).at(-1);
      const last = user?.content;
      if (last?.startsWith('<conversation>') && last.includes('browser-summary-')) {
        summaryRequests.push(request);
        if (last.endsWith('browser-summary-hold')) {
          res.on('close', () => { if (!res.writableEnded) summaryAborted = true; });
          res.writeHead(200, {'content-type': 'application/json'}).flushHeaders();
        } else if (last.endsWith('browser-summary-reject')) {
          res.end(JSON.stringify({calls:[{id:'unauthorized-summary-call', name:'add_numbers', arguments:'{}'}]}));
        } else {
          res.end(JSON.stringify({text:'Abandoned browser work summary'}));
        }
      }
      else if (last === 'test tool') { const tool = request.messages.find(m => m.role === 'tool'); res.end(JSON.stringify(tool ? {text:'result ' + tool.content} : {text:'',calls:[{id:'call-1',name:'add_numbers',arguments:'{\"a\":2,\"b\":3}'}]})); }
      else if (last === 'stream me') {
        res.setHeader('content-type', 'application/x-ndjson; charset=utf-8');
        const deltas = Buffer.from(
          JSON.stringify({type:'reasoning', delta:'thinking'}) + '\r\n' +
          JSON.stringify({type:'text', delta:'Hello 🌅'}) + '\n'
        );
        const split = deltas.indexOf(Buffer.from('🌅')) + 1;
        finishStream = () => res.end(
          JSON.stringify({type:'text', delta:' world'}) + '\n' +
          JSON.stringify({type:'complete', usage:{input_tokens:4, output_tokens:5}}) + '\n'
        );
        res.write(deltas.subarray(0, split));
        setTimeout(() => { if (!res.destroyed) res.write(deltas.subarray(split)); }, 25);
      }
      else if (last === 'truncated stream') {
        res.setHeader('content-type', 'application/x-ndjson');
        res.end(JSON.stringify({type:'text', delta:'partial'}) + '\n');
      }
      else if (last === 'stream tool') {
        const tool = request.messages.find(m => m.role === 'tool');
        if (tool) res.end(JSON.stringify({text:'streamed result ' + tool.content}));
        else {
          res.setHeader('content-type', 'application/x-ndjson');
          const call = {id:'streamed-call', name:'add_numbers', arguments:JSON.stringify({a:3, b:4})};
          res.end(JSON.stringify({type:'complete', calls:[call]}) + '\n');
        }
      }
      else if (last === 'unterminated stream') {
        res.setHeader('content-type', 'application/x-ndjson');
        const call = {id:'unframed-call', name:'add_numbers', arguments:JSON.stringify({a:2, b:3})};
        res.end(JSON.stringify({type:'complete', calls:[call]}));
      }
      else if (last === 'cancel stream') {
        res.setHeader('content-type', 'application/x-ndjson');
        res.on('close', () => { if (!res.writableEnded) streamAborted = true; });
        res.write(JSON.stringify({type:'text', delta:'waiting for cancellation'}) + '\n');
      }
      else if (last === 'invalid stream') {
        res.setHeader('content-type', 'application/x-ndjson');
        const call = {id:'invalid-call', name:'add_numbers', arguments:JSON.stringify({a:2, b:3})};
        res.end(
          JSON.stringify({type:'tool_call_delta', index:0, ...call}) + '\n' +
          JSON.stringify({type:'complete', calls:[call]}) + '\n' +
          JSON.stringify({type:'text', delta:'invalid trailer'}) + '\n'
        );
      }
      else if (last === 'resume me' && ++resumeRequests === 1) { setTimeout(() => { if (!res.destroyed) res.end(JSON.stringify({text:'too late'})); }, 5000); }
      else if (last === 'resume me') { res.end(JSON.stringify({text:'resumed'})); }
      else if (user?.role === 'user_with_images') { res.end(JSON.stringify({text:'images received'})); }
      else if (last === 'malformed') { res.end('{}'); }
      else if (last === 'fail me') { res.writeHead(403).end('private'); }
      else if (last === 'tree original') { res.end(JSON.stringify({text:'original branch answer'})); }
      else if (last === 'tree revised') { res.end(JSON.stringify({text:'revised branch answer'})); }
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
const expectExportError = (session, part) => {
  let error;
  try { session.export_branch_jsonl(); } catch (e) { error = e; }
  assert(error && String(error).includes(part), String(error));
};
const piBranch = session => {
  const text = session.export_branch_jsonl();
  assert(text.endsWith('\\n'), 'Pi JSONL has no terminating newline');
  const [header, ...entries] = text.trimEnd().split('\\n').map(line => JSON.parse(line));
  assert(header.type === 'session' && header.version === 3 && typeof header.id === 'string', 'Pi JSONL header');
  assert(Number.isFinite(Date.parse(header.timestamp)), 'Pi JSONL header timestamp');
  assert(entries.every((entry, i) => entry.parentId === (i ? entries[i - 1].id : null)), 'Pi JSONL parent chain');
  return {text, header, entries};
};
const promptImages = ${JSON.stringify(promptImages)};
const imagesWithPiType = promptImages.map(image => ({ type: 'image', ...image }));
const assertImageMessages = session => {
  const images = JSON.parse(session.messages()).filter(m => m.role === 'user_with_images');
  assert(images.length === 2, 'image messages missing');
  assert(images[0].content === 'look at these' && JSON.stringify(images[0].images) === JSON.stringify(promptImages), 'mixed prompt did not retain image data and order');
  assert(images[1].content === '' && JSON.stringify(images[1].images) === JSON.stringify(promptImages.slice(0, 1)), 'image-only prompt not retained');
};
const holdForkLock = key => {
  const originalRequest = LockManager.prototype.request;
  let acquired;
  let resume;
  const entered = new Promise(resolve => { acquired = resolve; });
  const paused = new Promise(resolve => { resume = resolve; });
  LockManager.prototype.request = function(name, options, callback) {
    if (name !== 'pi-rs:session:' + key) return originalRequest.apply(this, arguments);
    return originalRequest.call(this, name, options, async lock => {
      acquired();
      await paused;
      return callback(lock);
    });
  };
  return {
    entered,
    release() {
      LockManager.prototype.request = originalRequest;
      resume();
    },
  };
};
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
    const branch = await BrowserSession.open('tree', base + '/gateway', 'test-model', 'secret', 1500);
    const restoredTree = JSON.parse(branch.tree());
    assert(restoredTree.headId === sessionStorage.getItem('tree-head'), 'selected head restored after page reload');
    assert(restoredTree.entries.some(e => e.event.type === 'assistant' && e.event.content === 'revised branch answer'), 'inactive branch restored after page reload');
    const restoredMessages = JSON.parse(branch.messages());
    assert(restoredMessages.some(m => m.content === 'original branch answer') && !restoredMessages.some(m => m.content === 'tree revised'), 'selected context restored after page reload');
    await branch.close(); expectExportError(branch, 'closed'); branch.free();
    const images = await BrowserSession.open('images', base + '/gateway', 'test-model', 'secret', 1500);
    assertImageMessages(images);
    assert(await images.prompt('image history') === 'answer two', 'text prompt after restored images');
    await images.close(); images.free();
    const child = await BrowserSession.open('fork-at', base + '/gateway', 'test-model', 'secret', 1500);
    assert(child.tree() === sessionStorage.getItem('fork-tree'), 'fork IDs and history restored after page reload');
    assert(JSON.parse(child.messages()).some(m => m.content === 'tree child continuation'), 'fork accepted its own prompt');
    await child.close(); child.free();
    const metadata = await BrowserSession.open('tree-metadata', base + '/gateway', 'test-model', 'secret', 5000);
    assert(metadata.tree() === sessionStorage.getItem('tree-metadata'), 'labels, timestamps and summary restored after page reload');
    assert(await metadata.prompt('tree metadata after reload') === 'answer two', 'summary context supports a later prompt');
    await metadata.close(); metadata.free();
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
  const busyTarget = JSON.parse(session.tree()).headId;
  const immediate = session.prompt('never sent'); session.cancel();
  await reject(immediate, 'cancel');
  const pending = session.prompt('cancel me');
  while (!(await (await fetch('/cancel-started')).json())) await new Promise(r => setTimeout(r, 20));
  await reject(Promise.resolve().then(() => session.tree()), 'busy');
  await reject(session.navigate_tree(busyTarget), 'busy');
  await reject(session.set_label(busyTarget, 'busy'), 'busy');
  await reject(session.navigate_tree_with_summary(busyTarget), 'busy');
  await reject(session.fork(busyTarget, 'fork-busy', 'at'), 'busy');
  assert(localStorage.getItem('pi-rs:session:fork-busy') === null, 'busy fork created a destination');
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
  const toolMessages = piBranch(toolSession).entries.filter(e => e.type === 'message').map(e => e.message);
  const toolCall = toolMessages.find(m => m.role === 'assistant' && m.stopReason === 'toolUse').content.find(block => block.type === 'toolCall');
  assert(toolCall.name === 'add_numbers' && toolCall.arguments.a === 2, 'Pi tool call encoding');
  const toolResult = toolMessages.find(m => m.role === 'toolResult');
  assert(toolResult.toolCallId === toolCall.id && toolResult.content[0].text === '5', 'Pi tool result encoding');
  await toolSession.close(); toolSession.free();
  const branch = await BrowserSession.open('tree', base + '/gateway', 'test-model', 'secret', 1500);
  const empty = piBranch(branch);
  assert(empty.entries.length === 0 && empty.header.cwd === '.', 'empty export has only a header');
  await branch.prompt('tree first');
  assert(await branch.prompt('tree original') === 'original branch answer', 'original branch response');
  const beforeNavigation = branch.tree();
  const original = JSON.parse(beforeNavigation);
  const originalUser = original.entries.find(e => e.event.type === 'user' && e.event.content === 'tree original');
  const originalAnswer = original.entries.find(e => e.event.type === 'assistant' && e.event.content === 'original branch answer');
  assert(originalUser && originalAnswer && original.entries.some(e => e.id === original.headId), 'tree entry IDs and head');
  await reject(branch.navigate_tree('invalid'), 'invalid tree entry ID');
  await reject(branch.navigate_tree('18446744073709551615'), 'invalid checkout target');
  const cancelledNavigation = branch.navigate_tree(originalUser.id);
  branch.cancel();
  await reject(cancelledNavigation, 'cancel');
  assert(branch.tree() === beforeNavigation, 'rejected navigation changed the tree');
  assert(await branch.navigate_tree(originalUser.id) === 'tree original', 'selected user returned editor text');
  assert(JSON.parse(branch.tree()).headId === originalUser.parentId, 'selected user moved to its parent');
  const rewound = JSON.parse(branch.messages());
  assert(rewound.some(m => m.content === 'tree first') && !rewound.some(m => m.content === 'tree original'), 'selected user was excluded from active context');
  assert(await branch.prompt('tree revised') === 'revised branch answer', 'revised branch response');
  const forkedTree = branch.tree();
  const forked = JSON.parse(forkedTree);
  const entriesById = new Map(forked.entries.map(e => [e.id, e]));
  let revisedChild = forked.entries.find(e => e.event.type === 'user' && e.event.content === 'tree revised');
  while (revisedChild && revisedChild.parentId !== originalUser.parentId) {
    revisedChild = entriesById.get(revisedChild.parentId);
  }
  assert(revisedChild && revisedChild.id !== originalUser.id, 'new prompt created a sibling branch');
  assert(forked.entries.some(e => e.id === originalAnswer.id), 'tree retained the inactive branch');
  const beforeExport = localStorage.getItem('pi-rs:session:tree');
  const revisedExport = piBranch(branch);
  assert(revisedExport.header.id === empty.header.id, 'export changed session identity');
  assert(revisedExport.text.includes('tree first') && revisedExport.text.includes('revised branch answer'), 'selected branch export lost messages');
  assert(!revisedExport.text.includes('tree original') && !revisedExport.text.includes('original branch answer'), 'export leaked sibling messages');
  assert(localStorage.getItem('pi-rs:session:tree') === beforeExport && branch.tree() === forkedTree, 'export mutated the journal');
  assert(await branch.navigate_tree(originalAnswer.id) === undefined, 'assistant navigation returned no editor text');
  const returned = JSON.parse(branch.tree());
  assert(returned.headId === originalAnswer.id && returned.entries.length === forked.entries.length, 'navigation restored the original branch without adding a tree node');
  const originalExport = piBranch(branch);
  assert(originalExport.text.includes('original branch answer') && !originalExport.text.includes('tree revised'), 'export did not follow branch navigation');
  assert(originalExport.entries[0].id === revisedExport.entries[0].id, 'shared ancestor changed ID');
  const samePosition = branch.tree();
  assert(await branch.navigate_tree(originalAnswer.id) === undefined && branch.tree() === samePosition, 'active assistant navigation was a no-op');
  const revisedAnswer = returned.entries.find(e => e.event.type === 'assistant' && e.event.content === 'revised branch answer');
  assert(revisedAnswer, 'inactive answer is selectable');
  await reject(branch.fork(revisedAnswer.id, 'fork-invalid'), 'requires a user entry');
  await reject(branch.fork('18446744073709551615', 'fork-invalid', 'at'), 'invalid fork entry ID');
  await reject(branch.fork(revisedAnswer.id, 'fork-invalid', 'invalid'), 'invalid fork position');
  await reject(branch.fork(revisedAnswer.id, '', 'at'), 'invalid session key');
  assert(localStorage.getItem('pi-rs:session:fork-invalid') === null, 'invalid fork created a destination');
  const cancelledFork = branch.fork(revisedAnswer.id, 'fork-cancelled', 'at');
  branch.cancel();
  await reject(cancelledFork, 'cancel');
  assert(localStorage.getItem('pi-rs:session:fork-cancelled') === null, 'cancelled fork created a destination');
  const cancelledGate = holdForkLock('fork-cancel-during-lock');
  const cancelledInFlight = branch.fork(revisedAnswer.id, 'fork-cancel-during-lock', 'at');
  await cancelledGate.entered;
  try {
    await reject(branch.close(), 'busy');
    expectExportError(branch, 'busy');
    branch.cancel();
  } finally { cancelledGate.release(); }
  await reject(cancelledInFlight, 'cancel');
  assert(branch.tree() === samePosition, 'cancelling a fork changed the source journal');
  assert(localStorage.getItem('pi-rs:session:fork-cancel-during-lock') === null, 'cancelling during lock acquisition published a fork');
  const cancelledDestination = await BrowserSession.open('fork-cancel-during-lock', base + '/gateway', 'test-model', 'secret', 1500);
  await cancelledDestination.close(); cancelledDestination.free();
  const disposedSource = await BrowserSession.open('fork-disposed-source', base + '/gateway', 'test-model', 'secret', 1500);
  const disposedGate = holdForkLock('fork-disposed-destination');
  const disposedInFlight = disposedSource.fork(JSON.parse(disposedSource.tree()).headId, 'fork-disposed-destination', 'at');
  await disposedGate.entered;
  try { disposedSource.free(); }
  finally { disposedGate.release(); }
  await reject(disposedInFlight, 'cancel');
  assert(localStorage.getItem('pi-rs:session:fork-disposed-destination') === null, 'free during lock acquisition published a fork');
  for (const key of ['fork-disposed-source', 'fork-disposed-destination']) {
    let reopened;
    const deadline = Date.now() + 3000;
    while (!reopened && Date.now() < deadline) {
      try { reopened = await BrowserSession.open(key, base + '/gateway', 'test-model', 'secret', 1500); }
      catch (error) { if (!String(error).includes('already open')) throw error; await new Promise(resolve => setTimeout(resolve, 20)); }
    }
    assert(reopened, 'freeing an active fork did not release the lock for ' + key);
    await reopened.close(); reopened.free();
  }
  const lockedDestination = await BrowserSession.open('fork-locked', base + '/gateway', 'test-model', 'secret', 1500);
  const existing = localStorage.getItem('pi-rs:session:fork-locked');
  await reject(branch.fork(revisedAnswer.id, 'fork-locked', 'at'), 'already open');
  await lockedDestination.close(); lockedDestination.free();
  await reject(branch.fork(revisedAnswer.id, 'fork-locked', 'at'), 'already exists');
  assert(localStorage.getItem('pi-rs:session:fork-locked') === existing, 'fork overwrote an existing destination');
  Storage.prototype.setItem = function(key, value) {
    if (key === 'pi-rs:session:fork-at') throw new DOMException('quota', 'QuotaExceededError');
    return originalSetItem.call(this, key, value);
  };
  try { await reject(branch.fork(revisedAnswer.id, 'fork-at', 'at'), 'storage write failed'); }
  finally { Storage.prototype.setItem = originalSetItem; }
  assert(localStorage.getItem('pi-rs:session:fork-at') === null, 'failed fork left a partial journal');
  assert(await branch.fork(revisedAnswer.id, 'fork-at', 'at') === undefined, 'fork at an inactive assistant');
  const child = await BrowserSession.open('fork-at', base + '/gateway', 'test-model', 'secret', 1500);
  const childTree = JSON.parse(child.tree());
  const sourceId = returned.entries.find(e => e.event.type === 'created').event.session_id;
  const childId = childTree.entries.find(e => e.event.type === 'created').event.session_id;
  assert(childId !== sourceId, 'fork must have its own session identity');
  assert(!childTree.entries.some(e => e.event.content === 'tree original'), 'fork retained an unrelated sibling');
  assert(JSON.parse(child.messages()).some(m => m.content === 'revised branch answer'), 'fork retained the selected assistant');
  await child.prompt('tree child continuation');
  sessionStorage.setItem('fork-tree', child.tree());
  await child.close(); child.free();
  assert(await branch.fork(originalUser.id, 'fork-before') === 'tree original', 'fork before a user returned draft text');
  const earlier = await BrowserSession.open('fork-before', base + '/gateway', 'test-model', 'secret', 1500);
  const earlierMessages = JSON.parse(earlier.messages());
  assert(earlierMessages.some(m => m.content === 'tree first') && !earlierMessages.some(m => m.content === 'tree original'), 'fork before excludes the selected user entry');
  await earlier.close(); earlier.free();
  assert(branch.tree() === samePosition, 'fork operations changed the source journal');
  sessionStorage.setItem('tree-head', returned.headId);
  await branch.close(); expectExportError(branch, 'closed'); branch.free();
  const imageSession = await BrowserSession.open('images', base + '/gateway', 'test-model', 'secret', 1500);
  const originalJournal = localStorage.getItem('pi-rs:session:images');
  await reject(imageSession.prompt_with_images('invalid shape', { images: promptImages }), 'invalid image attachments');
  await reject(imageSession.prompt_with_images('invalid image entry', [null]), 'invalid image attachments');
  await reject(imageSession.prompt_with_images('invalid MIME', [{ ...promptImages[0], mimeType: 'image/svg+xml' }]), 'invalid or oversized image content');
  await reject(imageSession.prompt_with_images('invalid base64', [{ ...promptImages[0], data: 'abc?' }]), 'invalid or oversized image content');
  const largeImage = { mimeType: 'image/png', data: 'A'.repeat(3 * 1024 * 1024) };
  await reject(imageSession.prompt_with_images('oversized image batch', [largeImage, largeImage, largeImage]), 'image attachments exceed size limit');
  const cancelledImage = imageSession.prompt_with_images('never sent image', imagesWithPiType);
  imageSession.cancel();
  await reject(cancelledImage, 'cancel');
  assert(localStorage.getItem('pi-rs:session:images') === originalJournal, 'invalid or cancelled image mutated journal');
  assert(await imageSession.prompt_with_images('look at these', imagesWithPiType) === 'images received', 'multimodal answer');
  assert(await imageSession.prompt_with_images('', imagesWithPiType.slice(0, 1)) === 'images received', 'image-only answer');
  assertImageMessages(imageSession);
  await imageSession.close(); imageSession.free();
  const standardFetch = globalThis.fetch;
  const scopedEndpoint = base + '/scoped-gateway';
  let scopedRequests = 0, startScopedRequest, abortScopedRequest;
  const scopedRequestStarted = new Promise(resolve => { startScopedRequest = resolve; });
  const scopedRequestAborted = new Promise(resolve => { abortScopedRequest = resolve; });
  const withDemo = await BrowserSession.open_demo_with_fetch('scoped-a', scopedEndpoint, 'provider-a', 'scoped-secret', 3000, async request => {
    scopedRequests++;
    assert(request instanceof Request && request.url === scopedEndpoint && request.method === 'POST', 'scoped fetch receives a POST Request');
    assert(request.credentials === 'omit' && request.redirect === 'error', 'scoped fetch request safety');
    assert(request.headers.get('Authorization') === 'Bearer scoped-secret', 'scoped fetch request authentication');
    const body = await request.json();
    assert(body.model === 'provider-a' && body.tools.some(tool => tool.name === 'add_numbers'), 'scoped model request');
    const lastUser = body.messages.filter(message => message.role === 'user').at(-1);
    if (lastUser.content === 'abort scoped fetch') {
      return new Promise((resolve, reject) => {
        request.signal.addEventListener('abort', () => {
          abortScopedRequest();
          reject(new DOMException('Aborted', 'AbortError'));
        }, {once:true});
        startScopedRequest();
      });
    }
    const tool = body.messages.find(message => message.role === 'tool');
    return Response.json(tool ? {text:'scoped tool result ' + tool.content} : {calls:[{id:'scoped-call', name:'add_numbers', arguments:'{\"a\":4,\"b\":6}'}]});
  });
  const withoutDemo = await BrowserSession.open_with_fetch('scoped-b', scopedEndpoint, 'provider-b', '', 3000, async request => {
    assert(!request.headers.has('Authorization'), 'scoped fetch leaked another session credential');
    const body = await request.json();
    assert(body.model === 'provider-b' && body.tools.length === 0, 'scoped sessions use separate fetch functions');
    return Response.json({text:'provider b'});
  });
  const scopedAnswers = await Promise.all([withDemo.prompt('use scoped tool'), withoutDemo.prompt('other scoped model')]);
  assert(scopedAnswers[0] === 'scoped tool result 10' && scopedAnswers[1] === 'provider b' && scopedRequests === 2, 'scoped fetch round trips');
  assert(!localStorage.getItem('pi-rs:session:scoped-a').includes('scoped-secret'), 'scoped token persisted');
  const scopedPending = withDemo.prompt('abort scoped fetch');
  await Promise.race([scopedRequestStarted, scopedPending]);
  withDemo.cancel();
  await reject(scopedPending, 'cancel');
  await Promise.race([scopedRequestAborted, new Promise((_, reject) => setTimeout(() => reject(Error('scoped fetch was not aborted')), 2000))]);
  await Promise.all([withDemo.close(), withoutDemo.close()]); withDemo.free(); withoutDemo.free();
  assert(globalThis.fetch === standardFetch, 'session fetch changed global Fetch');
  const throwing = await BrowserSession.open_with_fetch('scoped-c', scopedEndpoint, 'provider-c', '', 3000, () => { throw Error('private adapter detail'); });
  let fetchError;
  try { await throwing.prompt('fail'); } catch (error) { fetchError = String(error); }
  assert(fetchError?.includes('gateway request failed') && !fetchError.includes('private adapter detail'), 'scoped errors must be sanitized');
  await throwing.close(); throwing.free();
  const hostContent = [
    {type:'text', text:'One red pixel'},
    {type:'image', ...promptImages[0]},
  ];
  const hostInvocations = [];
  const hostRequests = [];
  let hostCancellation;
  const interruptedModes = ['cancel', 'ignore-cancel', 'timeout'];
  const unusableResults = {
    throw:'browser host tool callback failed',
    reject:'browser host tool callback failed',
    invalid:'invalid browser host tool result',
    oversized:'browser host tool result exceeds size limit',
  };
  const confirmedFailure = 'Fixture confirmed that no image result committed';
  const explicitFailure = 'Synthetic image explicitly unavailable';
  const hostSpec = {
    name:'synthetic_image',
    description:'Return one fixed synthetic image',
    parameters:{type:'object', properties:{mode:{enum:['success','known-failure',...Object.keys(unusableResults),...interruptedModes,'after-recovery']}}, required:['mode']},
  };
  const hostTool = {...hostSpec, parameters:JSON.stringify(hostSpec.parameters), execute(args, signal, operationId) {
    assert(/^[0-9a-f-]{36}$/.test(operationId), 'host invocation operation ID unavailable');
    assert(signal instanceof AbortSignal && !signal.aborted, 'missing host tool AbortSignal');
    hostInvocations.push({mode:args.mode, operationId});
    if (args.mode === 'known-failure') return {isError:true, content:[{type:'text', text:explicitFailure}]};
    if (args.mode === 'throw') throw Error('private synchronous callback detail');
    if (args.mode === 'reject') return Promise.reject(Error('private asynchronous callback detail'));
    if (args.mode === 'invalid') return {content:[{type:'image', mimeType:'image/svg+xml', data:'private invalid callback image payload'}]};
    if (args.mode === 'oversized') {
      const large = {type:'image', mimeType:'image/png', data:'A'.repeat(700000)};
      return {content:[large, large]};
    }
    if (interruptedModes.includes(args.mode)) {
      const {started, aborted, outcome} = hostCancellation;
      signal.addEventListener('abort', () => {
        aborted.resolve();
        if (args.mode === 'cancel') outcome.reject(new DOMException('Aborted', 'AbortError'));
      }, {once:true});
      started.resolve(operationId);
      return outcome.promise;
    }
    return Promise.resolve({content:hostContent, private:'ignored host metadata'});
  }};
  const sameImageResult = blocks => blocks?.length === 2 &&
    blocks[0].type === 'text' && blocks[0].text === hostContent[0].text &&
    blocks[1].type === 'image' && blocks[1].mimeType === hostContent[1].mimeType &&
    blocks[1].data === hostContent[1].data;
  const hostGateway = async request => {
    const body = await request.json();
    const spec = body.tools[0];
    assert(body.model === 'host-tool-fixture' && body.tools.length === 1 &&
      spec.name === hostSpec.name && spec.description === hostSpec.description &&
      JSON.stringify(spec.parameters) === JSON.stringify(hostSpec.parameters), 'missing registered model tool');
    hostRequests.push(body);
    const mode = body.messages.filter(m => m.role === 'user').at(-1).content;
    const id = 'host-' + mode;
    const result = body.messages.find(m => m.role === 'tool' && m.call_id === id);
    if (!result) return Response.json({calls:[{id, name:hostSpec.name, arguments:JSON.stringify({mode})}]});
    if (mode === 'success' || mode === 'after-recovery') {
      assert(result.is_structured && !result.is_error && sameImageResult(JSON.parse(result.content).data.content), 'model request lost structured tool image');
      assert(!result.content.includes('ignored host metadata'), 'host callback metadata escaped');
    } else if (mode === 'invalid-args') {
      assert(result.is_error, 'unvalidated arguments reached host tool');
    } else if (mode === 'known-failure') {
      const failure = JSON.parse(result.content).data;
      assert(result.is_structured && result.is_error && failure.isError === true &&
        failure.content[0].text === explicitFailure, 'explicit host failure was not terminal');
    } else {
      assert(result.is_error && result.content.includes(confirmedFailure), 'reconciliation did not supply the known outcome');
    }
    return Response.json({text:'observed ' + mode});
  };
  for (const tools of [
    [hostTool, hostTool],
    [{...hostTool, parameters:hostSpec.parameters}],
    [{...hostTool, parameters:'{'}],
    [{...hostTool, parameters:' '.repeat(65536) + hostTool.parameters}],
  ]) {
    await reject(BrowserSession.open_with_tools('bad-host-tool', scopedEndpoint, 'host-tool-fixture', '', 3000,
      tools, hostGateway), 'invalid browser host tool registration');
    assert(localStorage.getItem('pi-rs:session:bad-host-tool') === null, 'invalid tool registration created a journal');
  }
  const availableAfterInvalid = await BrowserSession.open('bad-host-tool', scopedEndpoint, 'host-tool-fixture', '', 3000);
  await availableAfterInvalid.close(); availableAfterInvalid.free();
  const hostToolSession = await BrowserSession.open_with_tools('host-tool', scopedEndpoint, 'host-tool-fixture', '', 3000, [hostTool], hostGateway);
  const hostEvents = [];
  const stopHostEvents = hostToolSession.subscribe(event => hostEvents.push(event));
  for (const mode of ['success', 'known-failure', 'invalid-args']) {
    assert(await hostToolSession.prompt(mode) === 'observed ' + mode, 'invalid host tool round trip for ' + mode);
  }
  assert(hostInvocations.map(call => call.mode).join(',') === 'success,known-failure', 'arguments were not validated before execution');
  const finished = hostEvents.find(e => e.type === 'entry_appended' && e.entry.event.type === 'tool_finished' &&
    e.entry.event.outcome.status === 'structured');
  assert(sameImageResult(finished?.entry.event.outcome.detail.data.content), 'committed tool image was missing from browser event');
  const attemptedReconcile = (session, id, evidence) =>
    Promise.resolve().then(() => session.reconcile_tool(id, false, evidence));
  const drainEvents = () => new Promise(resolve => setTimeout(resolve, 0));
  const rejectReconcile = async (session, id, evidence, reason, events = hostEvents) => {
    await drainEvents();
    const before = events.length;
    await reject(attemptedReconcile(session, id, evidence), reason);
    await drainEvents();
    assert(events.length === before, 'rejected reconciliation emitted a session event');
  };
  const reconcileWithEvent = async operationId => {
    await drainEvents();
    const before = hostEvents.length;
    hostToolSession.reconcile_tool(operationId, false, confirmedFailure);
    const committed = JSON.parse(hostToolSession.tree()).entries.at(-1);
    assert(committed?.event.type === 'tool_reconciled' && committed.event.operation_id === operationId,
      'missing committed reconciliation');
    await drainEvents();
    const events = hostEvents.slice(before);
    assert(events.length === 1 && events[0].type === 'entry_appended' &&
      JSON.stringify(events[0].entry) === JSON.stringify(committed),
      'subscriber did not receive exactly the committed reconciliation');
  };
  const recordedOutcome = operationId => JSON.parse(hostToolSession.tree()).entries.find(e =>
    e.event.type === 'tool_finished' && e.event.operation_id === operationId)?.event.outcome;
  const uncertainOperations = [];
  const knownFailureId = hostInvocations.find(call => call.mode === 'known-failure').operationId;
  await rejectReconcile(hostToolSession, knownFailureId, confirmedFailure, 'needs an uncertain operation');
  for (const [mode, reason] of Object.entries(unusableResults)) {
    const requestCount = hostRequests.length;
    await reject(hostToolSession.prompt(mode), 'requires reconciliation');
    const call = hostInvocations.at(-1);
    assert(call?.mode === mode, 'failed callback did not execute');
    const unknown = recordedOutcome(call.operationId);
    assert(unknown?.status === 'unknown' && unknown.detail === reason, 'unexpected callback failure disposition');
    assert(!hostToolSession.tree().includes('private'), 'private callback data leaked into journal');
    await reject(hostToolSession.resume(), 'requires reconciliation');
    assert(hostRequests.length === requestCount + 1, 'gateway continued with an uncertain tool result');
    uncertainOperations.push(call.operationId);
    await reconcileWithEvent(call.operationId);
    assert(await hostToolSession.resume() === 'observed ' + mode, 'failed to resume after reconciling callback result');
  }
  for (const mode of interruptedModes) {
    const started = Promise.withResolvers();
    const aborted = Promise.withResolvers();
    const outcome = Promise.withResolvers();
    hostCancellation = {started, aborted, outcome};
    const originalSetTimeout = globalThis.setTimeout;
    if (mode === 'timeout') {
      // Expedite the standard tool deadline for the pending synthetic callback.
      globalThis.setTimeout = (callback, ms, ...args) =>
        originalSetTimeout(callback, ms === 30000 ? 100 : ms, ...args);
    }
    let operationId;
    try {
      const pending = hostToolSession.prompt(mode);
      operationId = await Promise.race([started.promise, pending]);
      await reject(attemptedReconcile(hostToolSession, operationId, confirmedFailure), 'session busy');
      if (mode !== 'timeout') hostToolSession.cancel();
      await reject(pending, 'requires reconciliation');
    } finally {
      globalThis.setTimeout = originalSetTimeout;
    }
    uncertainOperations.push(operationId);
    const halted = recordedOutcome(operationId);
    const reason = mode === 'timeout' ? 'tool timed out' : 'cancelled after dispatch was committed';
    assert(halted?.status === 'unknown' && halted.detail === reason, 'unexpected dispatch interruption reason');
    await Promise.race([aborted.promise, new Promise((_, reject) => setTimeout(() => reject(Error('host tool abort not delivered')), 2000))]);
    outcome.resolve({content:[{type:'text', text:'late host result must be discarded'}]});
    await reject(hostToolSession.prompt('unconfirmed host operation'), 'requires reconciliation');
    await reject(hostToolSession.resume(), 'requires reconciliation');
    await rejectReconcile(hostToolSession, 'bad ID', confirmedFailure, 'invalid tool operation ID');
    await rejectReconcile(hostToolSession, crypto.randomUUID(), confirmedFailure, 'no matching browser host tool');
    await rejectReconcile(hostToolSession, operationId, '   ', 'requires authoritative evidence');
    await rejectReconcile(hostToolSession, operationId, 'x'.repeat(16385), 'requires authoritative evidence');
    await reconcileWithEvent(operationId);
    await rejectReconcile(hostToolSession, operationId, confirmedFailure, 'needs an uncertain operation');
    assert(await hostToolSession.resume() === 'observed ' + mode, 'failed to resume after host-confirmed failure');
  }
  assert(await hostToolSession.prompt('after-recovery') === 'observed after-recovery', 'next prompt stalled after reconciliation');
  stopHostEvents();
  await hostToolSession.close(); hostToolSession.free();
  const restoredToolSession = await BrowserSession.open_with_tools('host-tool', scopedEndpoint, 'host-tool-fixture', '', 3000, [hostTool]);
  const restoredToolMessages = restoredToolSession.messages();
  const restoredResult = JSON.parse(restoredToolMessages).find(m => m.role === 'tool' && m.call_id === 'host-success');
  assert(sameImageResult(JSON.parse(restoredResult?.content).data.content), 'tool image result was lost on reopening');
  const reconciliations = JSON.parse(restoredToolSession.tree()).entries.filter(e => e.event.type === 'tool_reconciled');
  for (const operationId of uncertainOperations) {
    assert(reconciliations.some(e => e.event.operation_id === operationId && e.event.outcome.detail === confirmedFailure),
      'host reconciliation did not survive reopen');
  }
  assert(!restoredToolMessages.includes('private') && !restoredToolMessages.includes('late host result'), 'discarded host result was persisted');
  await restoredToolSession.close(); restoredToolSession.free();
  const separateHostSession = await BrowserSession.open_with_tools('separate-host-key', scopedEndpoint, 'host-tool-fixture', '', 3000, [hostTool]);
  const separateEvents = [];
  const stopSeparateEvents = separateHostSession.subscribe(event => separateEvents.push(event));
  await rejectReconcile(separateHostSession, uncertainOperations[0], confirmedFailure,
    'no matching browser host tool', separateEvents);
  stopSeparateEvents();
  await separateHostSession.close(); separateHostSession.free();

  const streaming = await BrowserSession.open_demo('streaming', base + '/gateway', 'test-model', 'secret', 5000);
  const events = [];
  let callsBeforeUnsubscribing = 0;
  const stopAfterFirst = streaming.subscribe(() => {
    callsBeforeUnsubscribing++;
    stopAfterFirst();
    throw Error('test listener exception');
  });
  const stop = streaming.subscribe(event => events.push(event));
  const pendingStream = streaming.prompt('stream me');
  const streamDeadline = Date.now() + 3000;
  while (!events.some(e => e.type === 'text_delta') && Date.now() < streamDeadline) {
    await new Promise(r => setTimeout(r, 20));
  }
  assert(events.some(e => e.type === 'text_delta' && e.delta === 'Hello 🌅'), 'missing live split UTF-8 text delta: ' + JSON.stringify(events));
  assert(events.some(e => e.type === 'reasoning_delta' && e.delta === 'thinking'), 'missing live reasoning delta');
  assert(!events.some(e => e.type === 'run_ended'), 'run ended before server completion');
  assert(callsBeforeUnsubscribing === 1, 'unsubscribe from listener did not stop delivery');
  await fetch('/finish-stream', {method:'POST'});
  assert(await pendingStream === 'Hello 🌅 world', 'wrong assembled streamed response');
  await reject(streaming.prompt('truncated stream'), 'gateway stream ended without completion');
  await reject(streaming.prompt('invalid stream'), 'gateway stream has data after completion');
  await reject(streaming.prompt('unterminated stream'), 'gateway stream ended within a frame');
  const cancellableStream = streaming.prompt('cancel stream');
  const cancelStreamDeadline = Date.now() + 3000;
  while (!events.some(e => e.type === 'text_delta' && e.delta === 'waiting for cancellation') && Date.now() < cancelStreamDeadline) {
    await new Promise(r => setTimeout(r, 20));
  }
  assert(events.some(e => e.type === 'text_delta' && e.delta === 'waiting for cancellation'), 'missing delta before stream cancellation');
  streaming.cancel();
  await reject(cancellableStream, 'cancel');
  assert(await streaming.prompt('stream tool') === 'streamed result 7', 'streamed completed call did not round trip');
  assert(JSON.parse(streaming.messages()).every(m => !['invalid-call', 'unframed-call'].includes(m.call_id)), 'invalid stream stored a tool result');
  assert(events.some(e => e.type === 'tool_call_delta' && e.call.id === 'invalid-call'), 'tool generation progress missing');
  assert(events.some(e => e.type === 'entry_appended' && e.entry.event), 'committed records not observed');
  assert(events.some(e => e.type === 'run_ended' && e.succeeded), 'successful settlement not observed');
  stop();
  stop();
  const count = events.length;
  assert(await streaming.prompt('after stream failures') === 'answer two', 'run after stream failure');
  assert(events.length === count, 'events after unsubscribe');
  let closed = false;
  streaming.subscribe(event => { if (event.type === 'closed') closed = true; });
  await streaming.close();
  assert(closed, 'missing close event');
  streaming.free();
  const metadata = await BrowserSession.open_demo('tree-metadata', base + '/gateway', 'test-model', 'secret', 5000);
  await metadata.prompt('metadata shared history');
  await metadata.prompt('metadata selected draft');
  const target = JSON.parse(metadata.tree()).entries.find(e => e.event.type === 'user' && e.event.content === 'metadata selected draft');
  await metadata.navigate_tree(target.id);
  await metadata.prompt('metadata abandoned history');
  const metadataEntry = id => JSON.parse(metadata.tree()).entries.find(e => e.id === id);
  const originalMetadataMessages = metadata.messages();
  const beforeLabel = metadata.tree();
  await reject(metadata.set_label('none', 'bad'), 'invalid label target');
  await reject(metadata.set_label('18446744073709551615', 'bad'), 'invalid label target');
  assert(metadata.tree() === beforeLabel, 'invalid label changed the journal');
  await metadata.set_label(target.id, '  ');
  assert(metadataEntry(target.id).label === '  ', 'whitespace label was trimmed');
  await metadata.set_label(target.id, '');
  assert(!('label' in metadataEntry(target.id)) && !('labelTimestamp' in metadataEntry(target.id)), 'empty label did not clear the bookmark');
  await metadata.set_label(target.id, 'remove');
  await metadata.set_label(target.id);
  assert(!('label' in metadataEntry(target.id)), 'omitting a label did not clear it');
  await metadata.set_label(target.id, 'selected draft');
  assert(metadataEntry(target.id).label === 'selected draft' && Number.isFinite(Date.parse(metadataEntry(target.id).labelTimestamp)), 'inactive label or timestamp missing');
  assert(metadata.messages() === originalMetadataMessages, 'labeling an inactive entry changed the active conversation');

  await reject(metadata.navigate_tree_with_summary(target.id, 'browser-summary-reject'), 'branch summary attempted a tool call');
  const heldSummary = metadata.navigate_tree_with_summary(target.id, 'browser-summary-hold');
  while (!(await (await fetch('/summary-started')).json())) await new Promise(r => setTimeout(r, 20));
  await reject(metadata.close(), 'busy');
  metadata.cancel();
  await reject(heldSummary, 'cancel');
  const afterCancelledSummary = JSON.parse(metadata.tree());
  assert(metadata.messages() === originalMetadataMessages && !afterCancelledSummary.entries.some(e => e.event.type === 'branch_summary'), 'failed summary changed the active branch');
  const summary = await metadata.navigate_tree_with_summary(target.id, 'browser-summary-focus', true);
  assert(summary.editorText === 'metadata selected draft' && typeof summary.summaryEntryId === 'string', 'summary did not return the draft or entry ID');
  const summaryEntry = metadataEntry(summary.summaryEntryId);
  assert(summaryEntry.event.type === 'branch_summary' && summaryEntry.event.summary === 'Abandoned browser work summary' && summaryEntry.parentId === target.parentId, 'summary appeared at the wrong branch point');
  assert(JSON.parse(metadata.tree()).headId === summary.summaryEntryId, 'summary is not the new active head');
  const noChange = metadata.tree();
  const noSummary = await metadata.navigate_tree_with_summary(summary.summaryEntryId, 'browser-summary-noop');
  assert(Object.keys(noSummary).length === 0 && metadata.tree() === noChange, 'navigating to the active summary generated more text');
  await metadata.set_label(summary.summaryEntryId, 'handoff');
  const summaryLabel = metadataEntry(summary.summaryEntryId);
  await metadata.fork(summary.summaryEntryId, 'tree-summary-fork', 'at');
  const summaryFork = await BrowserSession.open('tree-summary-fork', base + '/gateway', 'test-model', 'secret', 5000);
  assert(JSON.parse(summaryFork.tree()).entries.some(e => e.event.summary === summaryEntry.event.summary && e.label === 'handoff' && e.labelTimestamp === summaryLabel.labelTimestamp), 'fork did not retain summary label and timestamp');
  await summaryFork.close(); summaryFork.free();
  sessionStorage.setItem('tree-metadata', metadata.tree());
  await metadata.close(); metadata.free();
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
      res.setHeader('content-type', 'text/html; charset=utf-8');
      res.end(`<!doctype html><script type="module">import init,{BrowserSession} from '/pkg/pi_rs_browser_sdk.js'; try { await init(); const session = await BrowserSession.open('test', ${JSON.stringify(origin)} + '/gateway', 'test-model', '', 1500); await session.close(); session.free(); parent.postMessage('unexpected', location.origin); } catch (e) { parent.postMessage(String(e).includes('already open') ? 'locked' : String(e), location.origin); }</script>`);
      return;
    }
    if (req.url === '/finish-stream' && req.method === 'POST') {
      finishStream();
      finishStream = undefined;
      res.writeHead(204).end();
      return;
    }
    if (req.url === '/resume-started') { res.setHeader('content-type', 'application/json'); res.end(JSON.stringify(resumeRequests > 0)); return; }
    if (req.url === '/cancel-started') { res.setHeader('content-type', 'application/json'); res.end(JSON.stringify(requests.some(r => r.messages.some(m => m.content === 'cancel me')))); return; }
    if (req.url === '/summary-started') { res.setHeader('content-type', 'application/json'); res.end(JSON.stringify(summaryRequests.some(r => r.messages.some(m => m.content.endsWith('browser-summary-hold'))))); return; }
    if (req.url === '/') { res.setHeader('content-type', 'text/html; charset=utf-8'); res.end(html); return; }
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
    if (requests.some(r => r.messages.some(m => m.role === 'tool' && ['invalid-call', 'unframed-call'].includes(m.call_id)))) throw Error('malformed stream dispatched an unauthorized tool call');
    const imageRequests = requests.filter(r => r.messages.some(m => m.role === 'user_with_images'));
    if (imageRequests.length !== 3) throw Error('unexpected number of image requests');
    const imageHistory = imageRequests[2].messages.filter(m => m.role === 'user_with_images');
    if (imageHistory.length !== 2 || imageHistory[0].content !== 'look at these' ||
        JSON.stringify(imageHistory[0].images) !== JSON.stringify(promptImages) ||
        imageHistory[1].content !== '' || JSON.stringify(imageHistory[1].images) !== JSON.stringify(promptImages.slice(0, 1))) {
      throw Error('restored images were not transmitted to gateway');
    }
    const rejectedImageInputs = ['invalid shape', 'invalid image entry', 'invalid MIME', 'invalid base64', 'oversized image batch', 'never sent image'];
    if (requests.some(r => r.messages.some(m => rejectedImageInputs.includes(m.content)))) throw Error('invalid or cancelled image dispatched a request');
    if (requests.some(r => r.model.startsWith('provider-'))) throw Error('scoped fetch reached the network gateway');
    if (resumeRequests !== 2) throw Error('interrupted request was not resumed exactly once');
    if (requests.some(r => r._auth !== 'Bearer secret')) throw Error('gateway authorization header missing');
    if (requests.length < 4 || !requests[1].messages.some(m => m.content === 'first') || !requests[1].messages.some(m => m.content === 'answer one')) throw Error('restored context was not sent to gateway');
    const revised = requests.find(r => r.messages.filter(m => m.role === 'user').at(-1)?.content === 'tree revised');
    if (!revised?.messages.some(m => m.content === 'tree first') || revised.messages.some(m => m.content === 'tree original' || m.content === 'original branch answer')) throw Error('gateway received the wrong branch context');
    const continued = requests.find(r => r.messages.filter(m => m.role === 'user').at(-1)?.content === 'tree child continuation');
    if (!continued?.messages.some(m => m.content === 'revised branch answer') || continued.messages.some(m => m.content === 'tree original')) throw Error('gateway received the wrong fork context');
    if (summaryRequests.length !== 3 || !summaryAborted || summaryRequests.some(r => r.tools.length !== 0)) throw Error('unexpected summary calls, cancellation, or tool declarations');
    const summaryPrompt = summaryRequests[2].messages.filter(m => m.role === 'user').at(-1).content;
    if (!summaryPrompt.includes('metadata abandoned history') || summaryPrompt.includes('metadata shared history') || summaryPrompt.includes('metadata selected draft') || summaryPrompt.includes('Additional focus')) throw Error('summary request included the wrong context or instructions');
    const afterSummary = requests.find(r => r.messages.some(m => m.content === 'tree metadata after reload'));
    if (!afterSummary?.messages.some(m => m.content.includes('Abandoned browser work summary')) || afterSummary.messages.some(m => m.content === 'metadata abandoned history' || m.content === 'metadata selected draft')) throw Error('restored summary did not replace the abandoned branch context');
    if (requests.some(r => r.messages.some(m => m.call_id === 'unauthorized-summary-call'))) throw Error('summary executed a tool call');
    if (!aborted) throw Error('cancel did not abort network request');
    if (!streamAborted) throw Error('cancel did not close the NDJSON stream');
    console.log(`browser SDK ${manual ? 'manual-browser' : 'Chrome'} integration passed (restore, image prompts, lock, cancellation, Fetch, scoped adapters, live events, tree navigation, forks, labels, summaries and host tool results)`);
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
