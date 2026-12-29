// A service that starts its own daemon, vouches for itself once and then hangs.
import { spawn } from 'node:child_process';
import { setTimeout as sleep } from 'node:timers/promises';
import { MeshCoreClient } from '../bindings/node/client.mjs';

const [config, socket, how] = process.argv.slice(2);
spawn(process.env.MESHD, ['--config', config], {stdio:['ignore','ignore','inherit']});
const client = new MeshCoreClient(socket);
let answer;
while (!answer) { await sleep(100); answer = await client.ready(500, 1500).catch(() => null); }
if (!answer.restarts) throw new Error('the daemon does not watch the process that started it');
console.log('watched');
if (how === 'stopped') process.kill(process.pid, 'SIGSTOP');
for (;;);
