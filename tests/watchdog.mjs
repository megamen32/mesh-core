// MESHD and MESH_ROSTER point at the two built binaries; by default the ones in target/debug.
// A service that starts its own daemon, vouches for itself and hangs is ended by that daemon.
// A process that did not start the daemon is not watched.
import assert from 'node:assert/strict';
import { execFileSync, spawn } from 'node:child_process';
import { randomBytes } from 'node:crypto';
import { createSocket } from 'node:dgram';
import { once } from 'node:events';
import { existsSync } from 'node:fs';
import { mkdtemp, mkdir, realpath, writeFile, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { setTimeout as setTimer } from 'node:timers';
import { setTimeout as sleep } from 'node:timers/promises';
import { fileURLToPath } from 'node:url';
import { MeshCoreClient } from '../bindings/node/client.mjs';

const windows = process.platform === 'win32';
const built = name => fileURLToPath(new URL(`../target/debug/${name}${windows ? '.exe' : ''}`, import.meta.url));
const meshd = process.env.MESHD ?? built('meshd');
const meshRoster = process.env.MESH_ROSTER ?? built('mesh-roster');
// The daemon wants a directory without a link in its path, as /var is on macOS.
const base = await realpath(await mkdtemp(join(tmpdir(), 'watchdog-')));
const dir = join(base, 'node');
const goParent = process.env.GO_WATCHDOG_PARENT;
const socket = goParent ? execFileSync(goParent, ['endpoint', dir], {encoding:'utf8'}).trim() : windows ? `\\\\.\\pipe\\mesh-core-${randomBytes(8).toString('hex')}` : join(dir, 'core.sock');
const client = new MeshCoreClient(socket);
const roster = (...args) => execFileSync(meshRoster, args, {encoding:'utf8'}).trim();
let service;
try {
  await mkdir(dir, {mode:0o700});
  const domainKey = join(base, 'domain');
  const pub = roster('keygen', '--key', domainKey);
  const node = roster('keygen', '--key', join(dir, 'node.key'));
  // Keep an OS-allocated UDP port long enough to determine a signed direct hint.
  const udp = createSocket('udp4');
  udp.bind(0, '127.0.0.1');
  await once(udp, 'listening');
  const address = `127.0.0.1:${udp.address().port}`;
  udp.close();
  await writeFile(join(base, 'draft'), JSON.stringify({domain_id:'local-test', version:1, issued_at_hlc:{physical_ms:1, logical:0}, ordered_roles:['control plane'], nodes:[{node_id:node, name:'0', priority:0, roles:['candidate'], addrs_hint:[address]}]}));
  const signed = join(base, 'signed');
  await writeFile(signed, roster('sign', join(base, 'draft'), '--key', domainKey));
  const config = execFileSync(meshd, ['init-config', signed, pub, socket, dir], {encoding:'utf8'});
  await writeFile(join(dir, 'config'), `load_interval_secs = 1\nbind_addr = "${address}"\n${config.replace('use_n0_public_relays = true', 'use_n0_public_relays = false')}`);
  const start = () => spawn(goParent ?? process.execPath,
    goParent ? [join(dir, 'config'), socket] :
      [fileURLToPath(new URL('hanging-service.mjs', import.meta.url)), join(dir, 'config'), socket, 'busy', '5000'],
    {stdio:[goParent ? 'pipe' : 'ignore', 'pipe', goParent ? 'pipe' : 'inherit'], env:{...process.env, MESHD:meshd}});
  service = start();
  let out = '';
  let diagnostic = '';
  const attachOutput = child => {
    child.stdout.on('data', chunk => { out += chunk; });
    child.stderr?.on('data', chunk => { diagnostic = (diagnostic + chunk).slice(-65536); process.stderr.write(chunk); });
    child.stdin?.on('error', () => {}); // a killed parent may close its pipe before controlled cleanup
  };
  attachOutput(service);
  const ended = once(service, 'exit');
  for (let n = 0; n < 300 && !/^watched$/m.test(out) && service.exitCode === null && service.signalCode === null; n++) await sleep(100);
  assert.match(out, /^watched$/m, 'the daemon does not watch the process that started it');
  const stranger = 'const { MeshCoreClient } = await import(process.argv[1]); console.log((await new MeshCoreClient(process.argv[2]).ready(60000, 120000)).restarts)';
  assert.equal(execFileSync(process.execPath, ['--input-type=module', '-e', stranger, new URL('../bindings/node/client.mjs', import.meta.url).href, socket], {encoding:'utf8', timeout:15000}).trim(), 'false', 'a stranger is watched');
  let late = false;
  const guard = setTimer(() => { late = true; service.kill(); }, 60000);
  const exit = await ended;
  clearTimeout(guard);
  assert(!late, 'the hanging service was never ended');
  assert.notEqual(exit[0], 0, 'the service ended by itself');
  for (let n = 0; n < 50 && await client.status() !== null; n++) await sleep(100);
  assert.equal(await client.status(), null, 'the daemon outlived its service');
  if (!windows) assert(!existsSync(socket), 'the daemon left its socket in the way of the next one');
  console.log('PASS the daemon ends the hanging service that started it and leaves; a stranger is not watched');
  if (goParent) {
    const receipt = diagnostic.match(/reason=ready_timeout elapsed_ms=(\d+) last_success_unix_ms=(\d+)/);
    assert(receipt && Number(receipt[1]) >= 5000 && Number(receipt[2]) > 0,
      'restart lacks observed silence duration and last successful readiness');
    // The restarted product starts another daemon with the same config. The
    // persistent one-hour fence must survive both processes' disappearance.
    service = start();
    out = '';
    diagnostic = '';
    attachOutput(service);
    const secondEnded = once(service, 'exit');
    for (let n = 0; n < 300 && !/^watched$/m.test(out) && service.exitCode === null && service.signalCode === null; n++) await sleep(100);
    assert.match(out, /^watched$/m, 'second Go parent could not recover and renew readiness');
    assert(await client.status() !== null, 'the second daemon does not answer');
    await sleep(7000);
    assert.equal(service.exitCode, null, 'the same service was restarted twice inside the hour');
    assert.equal(service.signalCode, null, 'the same service received a second signal inside the hour');
    assert(await client.status() !== null, 'second daemon stopped inside the cooldown');
    assert.match(diagnostic, /restarted within the hour/, 'second hang did not reach the persistent restart fence');
    service.stdin.end('stop\n');
    assert.deepEqual(await secondEnded, [0, null], 'controlled synthetic cleanup failed');
    console.log('PASS real Go parent recovers and survives its second hang within the hour');
  }
} finally {
  if (service?.stdin?.writable) service.stdin.end('stop\n');
  if (service?.exitCode === null && service?.signalCode === null) {
    await sleep(200);
    service.kill();
  }
  await rm(base, {recursive:true, force:true, maxRetries:20, retryDelay:100}).catch(() => {});
}
