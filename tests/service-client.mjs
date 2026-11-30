// Focused integration: real compiled Rust executable + real Node HTTP client.
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { mkdtemp, chmod, lstat, rm, rmdir } from 'node:fs/promises';
import path from 'node:path';
import assert from 'node:assert/strict';
import { MeshCoreClient } from '../bindings/node/client.mjs';

const directory = await mkdtemp(path.join(process.env.TMPDIR, 'rpc-'));
await chmod(directory, 0o700);
const socket = path.join(directory, 'core.sock');
assert(Buffer.byteLength(socket) < 104, 'private Unix path exceeds native bound');
let processHandle = spawn(process.argv[2], ['--socket', socket], { stdio: ['ignore', 'ignore', 'inherit'] });
let exited = once(processHandle, 'exit');
try {
  let ready = false;
  for (let i = 0; i < 40; i++) {
    try { await lstat(socket); ready = true; break; } catch {}
    if (processHandle.exitCode !== null) throw new Error('real core exited during startup');
    await new Promise(resolve => setTimeout(resolve, 25));
  }
  assert(ready, 'real core socket unavailable');
  const client = new MeshCoreClient(socket);
  if (process.argv.includes('--t13')) {
    const { checkPlacement } = await import('./t13-placement.mjs');
    const fixture = await mkdtemp(path.join(directory, 'workers-'));
    try { await checkPlacement(client, fixture); }
    finally { await rm(fixture, { recursive: true }); }
  }
  const input = { local_host_id: 'consumer-a', known_hosts: ['peer-b'], hosts: 'peer-b', request_id: 'exact-id', origin_host: 'consumer-a' };
  const first = await client.normalize(input);
  assert.deepEqual(first, { hosts: ['peer-b'], request_id: 'exact-id', origin_host: 'consumer-a', hop_count: 0 });
  await assert.rejects(client.normalize({ local_host_id: 'consumer-c', known_hosts: [], hosts: 'peer-b' }));
  const repeated = await client.normalize(input);
  assert.deepEqual(repeated, first);
  await assert.rejects(client.normalize({ ...input, hosts: '*', hop_count: 1 }));
  const whisper = 'whisper:large-v3', ocr = 'ocr:pdf:bytes:4m';
  const gpu = (accelerator, util, vram_free_mb) => ({ accelerator, util, vram_free_mb });
  const nodes = [
    { node_id: 'busy', path: 'direct', queue_len: 6, accelerators: [gpu('cuda', 95, 8192)] },
    { node_id: 'idle', path: 'direct', classes_supported: [whisper], accelerators: [gpu('cuda', 3, 12288)] },
    { node_id: 'mac', path: 'relay', ram_free_mb: 16384, accelerators: [gpu('metal', 15)], jobs_per_second: { [ocr]: 4 } },
    { node_id: 'stale', stale: true }
  ];
  const task = { task_id: 'asr-1', class: whisper, resources: { gpu_vram_mb: 6144, accelerators_allowed: ['cuda', 'metal'] },
    limits: { deadline_s: 60, max_attempts: 2 } };
  const placement = { task, nodes, hop_info: { local_host_id: 'mac' } };
  const asr = await client.place(placement);
  assert.equal(asr.next.node_id, 'idle');
  const pdf = await client.place({ ...placement, task: { ...task, class: ocr, task_id: 'pdf-1', input_bytes: 2000000, resources: {} } });
  assert.equal(pdf.next.node_id, 'mac');
  const retry = await client.place({ ...placement, failed_nodes: ['idle'] });
  assert.deepEqual(retry.next, { task_id: task.task_id, node_id: 'mac' });
  await assert.rejects(client.place({ ...placement, hop_info: { local_host_id: 'mac', hop_count: 2 } }));
  console.log(JSON.stringify({ whisper: asr.ranked[0], ocr: pdf.ranked[0], afterUnknown: retry.next }));
  processHandle.kill('SIGTERM');
  assert.equal((await exited)[0], 0, 'graceful SIGTERM failed');
  await assert.rejects(lstat(socket), { code: 'ENOENT' });
  await assert.rejects(client.place(placement), /core unavailable/);
  processHandle = spawn(process.argv[2], ['--socket', socket], { stdio: ['ignore', 'ignore', 'inherit'] });
  exited = once(processHandle, 'exit');
  for (let i = 0; i < 40; i++) {
    try { await lstat(socket); break; } catch {}
    await new Promise(resolve => setTimeout(resolve, 25));
  }
  assert.deepEqual(await client.normalize(input), first, 'same socket restart must preserve stateless route');
  console.log(JSON.stringify({ restartSameSocket: true, realExecutable: true, nodeBinding: true, scopeStateless: true, sameId: true, mutationOrFleetAcceptance: false }));
} finally {
  if (processHandle.exitCode === null) processHandle.kill('SIGTERM');
  const timer = setTimeout(() => processHandle.kill('SIGKILL'), 2000);
  await exited; clearTimeout(timer);
  // Only this exact socket in the owned temporary directory, after child exit.
  await rm(socket, { force: true }); await rmdir(directory);
}
