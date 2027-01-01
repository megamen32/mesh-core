// A service that starts its own daemon, vouches for itself once and then hangs or pauses.
import { spawn } from 'node:child_process';
import { setTimeout as sleep } from 'node:timers/promises';
import { fileURLToPath } from 'node:url';
import { MeshCoreClient } from '../bindings/node/client.mjs';

const [config, socket, how, restartAfter = 1500] = process.argv.slice(2);
// By default the daemon built in this checkout.
const meshd = process.env.MESHD ?? fileURLToPath(new URL(`../target/debug/meshd${process.platform === 'win32' ? '.exe' : ''}`, import.meta.url));
const daemon = spawn(meshd, ['--config', config], {stdio:['ignore','ignore','inherit']});
const client = new MeshCoreClient(socket);
let answer;
while (!answer) { await sleep(100); answer = await client.ready(500, Number(restartAfter)).catch(() => null); }
if (!answer.restarts) throw new Error('the daemon does not watch the process that started it');
console.log('watched');
if (how === 'stopped') process.kill(process.pid, 'SIGSTOP');
if (how === 'silent') {
  // It only paused, so the first signal wakes it and it vouches for itself again.
  // Exit code 1 says that no signal came.
  let woken = false;
  process.on('SIGABRT', async () => { woken = true; await client.ready(500, 60000); });
  await sleep(14000);
  daemon.kill();
  await new Promise(done => daemon.exitCode === null && daemon.signalCode === null ? daemon.once('exit', done) : done());
  process.exit(woken ? 0 : 1);
}
for (;;);
