import { test } from 'node:test';
import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { mkdir, mkdtemp, rm, truncate, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const checker = fileURLToPath(new URL('./check-pages-size.mjs', import.meta.url));
const limit = 25 * 1024 * 1024;

test('reports WASM bytes and checks the Pages limit per asset, including nested files', async (t) => {
  const root = await mkdtemp(path.join(tmpdir(), 'pi-pages-size-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  await mkdir(path.join(root, 'pkg'));
  const wasm = path.join(root, 'pkg', 'sdk.wasm');
  const js = path.join(root, 'app.js');
  const check = () => spawnSync(process.execPath, [checker, root], { encoding: 'utf8' });

  await writeFile(wasm, '');
  await truncate(wasm, limit);
  await writeFile(js, 'export {};');
  const exact = check();
  assert.equal(exact.status, 0, exact.stderr);
  assert.equal(exact.stdout.trim(), 'Pages asset pkg/sdk.wasm (26214400 of 26214400 bytes)');

  await truncate(wasm, limit + 1);
  const oversizedWasm = check();
  assert.equal(oversizedWasm.status, 1);
  assert.match(oversizedWasm.stderr, /sdk\.wasm is 26214401 bytes; Pages limit is 26214400/);

  await truncate(wasm, 8);
  await truncate(js, limit + 1);
  const oversizedJs = check();
  assert.equal(oversizedJs.status, 1);
  assert.match(oversizedJs.stderr, /app\.js is 26214401 bytes; Pages limit is 26214400/);
});
