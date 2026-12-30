// MESHD and MESH_ROSTER point at the two built binaries.
import assert from 'node:assert/strict';
import { execFileSync, spawn } from 'node:child_process';
import { once } from 'node:events';
import { existsSync } from 'node:fs';
import { mkdtemp, mkdir, writeFile, rm } from 'node:fs/promises';
import net from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { setTimeout as setTimer } from 'node:timers';
import { setTimeout as sleep } from 'node:timers/promises';
import { MeshCoreClient } from '../bindings/node/client.mjs';

const base = await mkdtemp(join(tmpdir(), 'meshd-'));
const paths = [join(base, 'a'), join(base, 'b')];
const clients = paths.map(p => new MeshCoreClient(join(p, 'core.sock')));
const roster = (...args) => execFileSync(process.env.MESH_ROSTER, args, {encoding:'utf8'}).trim();
const children = [];
const app = net.createServer({allowHalfOpen:true}, socket => {
  let data = '';
  socket.on('data', chunk => { data += chunk; });
  socket.on('end', () => {
    const { task_id, body } = JSON.parse(data);
    socket.end(JSON.stringify({task_id, body, calls:++calls}));
  });
});
const raw = net.createServer({allowHalfOpen:true}, socket => { socket.on('error',()=>{}); socket.pipe(socket); });
let calls = 0;
try {
  assert.equal(await clients[0].status(), null);
  const domainKey = join(base,'domain');
  const pub = roster('keygen','--key',domainKey);
  const nodes = [];
  for (const [i,p] of paths.entries()) {
    await mkdir(p,{mode:0o700});
    const id = roster('keygen','--key',join(p,'node.key'));
    // Keep an OS-allocated UDP port long enough to determine a signed direct hint.
    const {createSocket} = await import('node:dgram');
    const udp = createSocket('udp4');
    udp.bind(0,'127.0.0.1');
    await once(udp,'listening');
    nodes.push({node_id:id, name:String(i), priority:i, roles:['candidate'],addrs_hint:['127.0.0.1:'+udp.address().port]});
    udp.close();
  }
  // A signed member that never runs: packets to it are lost, not refused.
  const absent = {node_id:roster('keygen','--key',join(base,'absent')), name:'absent', priority:9, roles:['candidate']};
  const silentPort = (await import('node:dgram')).createSocket('udp4');
  silentPort.bind(0,'127.0.0.1');
  await once(silentPort,'listening');
  silentPort.unref();
  absent.addrs_hint = ['127.0.0.1:'+silentPort.address().port];
  nodes.push(absent);
  await writeFile(join(base,'draft'),JSON.stringify({domain_id:'local-test',version:1,issued_at_hlc:{physical_ms:1,logical:0},ordered_roles:['control plane'],nodes}));
  const signed = join(base,'signed');
  await writeFile(signed,roster('sign',join(base,'draft'),'--key',domainKey));
  const appPath = join(base,'echo.sock');
  app.listen(appPath);
  await once(app,'listening');
  const rawPath = join(base,'raw.sock');
  raw.listen(rawPath);
  await once(raw,'listening');
  for (const [i,p] of paths.entries()) {
    const config = execFileSync(process.env.MESHD,['init-config',signed,pub,join(p,'core.sock'),p],{encoding:'utf8'});
    await writeFile(join(p,'config'), 'load_interval_secs = 1\nbind_addr = "'+nodes[i].addrs_hint[0]+'"\n'+config.replace('use_n0_public_relays = true','use_n0_public_relays = false')+'\n[services]\necho = '+JSON.stringify(appPath)+'\n[stream_services]\nraw = '+JSON.stringify(rawPath));
    // A host may still run the former unit with 64 descriptors.
    const child = spawn('sh',['-c','ulimit -n 64; exec "$0" --config "$1"',process.env.MESHD,join(p,'config')],{stdio:['ignore','ignore','inherit']});
    children.push(child);
  }
  let loads;
  for (let i=0;i<100;i++) {
    loads = await clients[0].loads();
    if (loads?.loads.length===2) break;
    await sleep(100);
  }
  assert.equal(loads?.loads.length,2);
  assert(loads.loads.every(r => !r.stale));
  const status = await clients[0].status();
  assert.equal(status.roster.domain_id,'local-test');
  assert.equal((await clients[0].owner('control plane')).owner.owner_node_id,nodes[0].node_id);
  assert.deepEqual((await clients[0].peers()).peers.toSorted(),[nodes[1].node_id,absent.node_id].toSorted());
  assert.deepEqual((await clients[0].normalize({local_host_id:'a',known_hosts:[],hosts:'local'})).hosts,['a']);
  const request = {task_id:'same', peer:nodes[1].node_id,service:'echo',body:'hello'};
  const replies = await Promise.all([clients[0].send(request),clients[0].send(request)]);
  assert.deepEqual(replies,[{task_id:'same',body:'hello',calls:1},{task_id:'same',body:'hello',calls:1}]);
  await assert.rejects(clients[0].send({...request,body:'different'}));
  assert.equal(calls,1);
  const automatic = {peer:nodes[1].node_id,service:'echo',body:'automatic'};
  assert.deepEqual(await clients[0].send(automatic), await clients[0].send(automatic));
  assert.equal(calls,2);
  // A caller that only finished writing still gets its answer.
  const halfClosed = await new Promise((resolve, reject) => {
    const body = JSON.stringify({...automatic, body:'half'});
    const socket = net.connect({path:join(paths[0],'core.sock'), allowHalfOpen:true});
    let answer = '';
    socket.on('data', chunk => { answer += chunk; });
    socket.on('error', reject);
    socket.on('end', () => resolve(answer));
    socket.end(`POST /v1/send HTTP/1.1\r\nContent-Type: application/json\r\nContent-Length: ${body.length}\r\n\r\n${body}`);
  });
  assert.match(halfClosed, /^HTTP\/1\.1 200 /);
  // Calls to a peer that is not there must hold up neither local questions nor
  // calls to other peers, also when their callers have long gone.
  const silent = JSON.stringify({peer:absent.node_id, service:'echo', body:'x'});
  const call = body => {
    const socket = net.connect(join(paths[0],'core.sock'));
    socket.on('error', () => {});
    socket.write(`POST /v1/send HTTP/1.1\r\nContent-Type: application/json\r\nContent-Length: ${body.length}\r\n\r\n${body}`);
    return socket;
  };
  for (let i=0;i<100;i++) { const socket = call(silent); await sleep(10); socket.destroy(); }
  const waiting = Array.from({length:40}, () => call(silent));
  await sleep(100);
  const asked = performance.now();
  await clients[0].status();
  assert.equal((await clients[0].send({...automatic, body:'after'})).body, 'after');
  const took = performance.now() - asked;
  assert(took < 1000, `the daemon answered after ${Math.round(took)} ms`);
  waiting.forEach(socket => socket.destroy());
  // A byte stream to the peer's service has neither the RPC deadline nor its limit.
  const sockets = [];
  const open = (service) => new Promise((resolve, reject) => {
    const socket = net.connect({path:join(paths[0],'core.sock'), allowHalfOpen:true});
    sockets.push(socket);
    socket.on('error', reject);
    socket.on('end', () => reject(new Error('closed before the response head')));
    let head = Buffer.alloc(0);
    const read = chunk => {
      head = Buffer.concat([head, chunk]);
      const end = head.indexOf('\r\n\r\n');
      if (end < 0) return;
      socket.off('data', read);
      resolve({status:Number(head.toString('latin1').split(' ')[1]), rest:head.subarray(end+4), socket});
    };
    socket.on('data', read);
    socket.write(`GET /v1/stream?peer=${nodes[1].node_id}&service=${service} HTTP/1.1\r\nConnection: Upgrade\r\nUpgrade: mesh-stream\r\n\r\n`);
  });
  const refused = await open('absent');
  assert.equal(refused.status, 502);
  refused.socket.destroy();
  const stream = await open('raw');
  assert.equal(stream.status, 101);
  const chunks = [stream.rest];
  stream.socket.on('data', chunk => chunks.push(chunk));
  const payload = Buffer.alloc(400000, 'x');
  stream.socket.write(payload);
  // Many open streams must not take the slots of ordinary requests.
  const held = await Promise.all(Array.from({length:20}, () => open('raw')));
  assert.deepEqual(held.map(h => h.status), Array(20).fill(101));
  assert.equal((await clients[0].peers()).peers.length, 2);
  held.forEach(h => h.socket.destroy());
  await sleep(3200);
  stream.socket.end('tail');
  await once(stream.socket, 'end');
  const received = Buffer.concat(chunks).toString();
  const line = received.indexOf('\n');
  assert.deepEqual(JSON.parse(received.slice(0,line)), {peer:nodes[0].node_id, service:'raw'});
  assert.equal(received.slice(line+1), payload.toString()+'tail');
  // More streams than descriptors: the daemon refuses or waits, but stays up.
  const flood = Array.from({length:80}, () => open('raw').catch(() => null));
  await sleep(1500);
  sockets.forEach(s => s.destroy());
  await Promise.race([Promise.all(flood), sleep(100)]);
  assert.equal(children[0].exitCode, null);
  let after;
  for (let i=0;i<50 && after?.status!==101;i++) { await sleep(100); after = await open('raw').catch(() => null); }
  assert.equal(after?.status, 101);
  after.socket.destroy();
  // A node whose service cannot work gives up the role, and every member learns it.
  const owners = async () => (await Promise.all(clients.map(c => c.owner('control plane')))).map(r => r.owner.owner_node_id);
  const until = async (id, seconds) => {
    for (let i=0;i<seconds*10;i++) { if ((await owners()).every(o => o===id)) return i/10; await sleep(100); }
    assert.fail(`owners ${await owners()}, expected ${id}`);
  };
  await assert.rejects(clients[0].withdraw(600001));
  await assert.rejects(clients[0].withdraw(-1));
  assert.deepEqual(await owners(), [nodes[0].node_id, nodes[0].node_id]);
  await clients[0].withdraw(3000);
  await until(nodes[1].node_id, 5);
  assert.equal((await clients[1].status()).alive_table[nodes[0].node_id].withdrawn, true);
  // It ends without a second call; the role returns after the return delay.
  const waited = await until(nodes[0].node_id, 20);
  assert(waited > 8, `the role came back after ${waited} s`);
  console.log('PASS withdrawn owner hands over and returns by itself');
  // A service that vouched for itself and fell silent gives up the role until it speaks again.
  await assert.rejects(clients[0].ready(600001));
  for (let i=0;i<4;i++) { await clients[0].ready(2000); await sleep(1000); }
  assert.deepEqual(await owners(), [nodes[0].node_id, nodes[0].node_id]);
  await until(nodes[1].node_id, 6);
  await sleep(4000);
  assert.deepEqual(await owners(), [nodes[1].node_id, nodes[1].node_id]);
  await clients[0].ready(60000);
  await until(nodes[0].node_id, 20);
  console.log('PASS owner with a silent service hands over until the service speaks again');
  // Only the process that started the daemon can ask to be restarted, and it is when it hangs.
  const stranger = 'const { MeshCoreClient } = await import(process.argv[1]); console.log((await new MeshCoreClient(process.argv[2]).ready(60000, 120000)).restarts)';
  assert.equal(execFileSync(process.execPath,['--input-type=module','-e',stranger,new URL('../bindings/node/client.mjs',import.meta.url).href,join(paths[0],'core.sock')],{encoding:'utf8'}).trim(), 'false');
  await Promise.all(children.map(async child => { const stopped = once(child,'exit'); child.kill(); await stopped; }));
  const hang = async (i, how, expected) => {
    const socket = join(paths[i],'core.sock');
    const service = spawn(process.execPath,[new URL('hanging-service.mjs',import.meta.url).pathname,join(paths[i],'config'),socket,how],{stdio:['ignore','inherit','inherit']});
    let late = false;
    const guard = setTimer(() => { late = true; service.kill('SIGKILL'); }, 60000);
    const ended = await once(service,'exit');
    clearTimeout(guard);
    assert(!late, `the ${how} service was never ended`);
    assert.deepEqual(ended, expected, `a ${how} service`);
    for (let n=0;n<50 && existsSync(socket);n++) await sleep(100);
    assert(!existsSync(socket), 'the daemon left its socket in the way of the next one');
    assert.equal(await clients[i].status(), null, 'the daemon outlived its service');
  };
  await Promise.all(paths.slice(0,2).map(path => rm(join(path,'core.sock'),{force:true})));
  // One that only paused was not restarted, so it does not count; the restart after it does, for the next hour.
  const once_an_hour = async () => {
    await hang(0,'silent',[0,null]);
    await hang(0,'busy',[null,'SIGABRT']);
    await hang(0,'silent',[1,null]);
  };
  await Promise.all([once_an_hour(), hang(1,'stopped',[null,'SIGKILL'])]);
  console.log('PASS hanging service is ended once an hour, with its stacks if it can still write them');
  console.log('PASS signed roster, owner, peers, fresh loads, normalize, named RPC replay and absent daemon');
} finally {
  await Promise.all(children.map(async child => {
    if (child.exitCode!==null || child.signalCode!==null) return;
    const stopped=once(child,'exit'); child.kill(); await stopped;
  }));
  app.close(); raw.close();
  await rm(base,{recursive:true,force:true});
}
