// MESHD and MESH_ROSTER point at the two built binaries.
import assert from 'node:assert/strict';
import { execFileSync, spawn } from 'node:child_process';
import { once } from 'node:events';
import { mkdtemp, mkdir, writeFile, rm } from 'node:fs/promises';
import net from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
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
  await writeFile(join(base,'draft'),JSON.stringify({domain_id:'local-test',version:1,issued_at_hlc:{physical_ms:1,logical:0},ordered_roles:['control plane'],nodes}));
  const signed = join(base,'signed');
  await writeFile(signed,roster('sign',join(base,'draft'),'--key',domainKey));
  const appPath = join(base,'echo.sock');
  app.listen(appPath);
  await once(app,'listening');
  for (const [i,p] of paths.entries()) {
    const config = execFileSync(process.env.MESHD,['init-config',signed,pub,join(p,'core.sock'),p],{encoding:'utf8'});
    await writeFile(join(p,'config'), 'load_interval_secs = 1\nbind_addr = "'+nodes[i].addrs_hint[0]+'"\n'+config.replace('use_n0_public_relays = true','use_n0_public_relays = false')+'\n[services]\necho = '+JSON.stringify(appPath));
    const child = spawn(process.env.MESHD,['--config',join(p,'config')],{stdio:['ignore','ignore','inherit']});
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
  assert.deepEqual((await clients[0].peers()).peers,[nodes[1].node_id]);
  assert.deepEqual((await clients[0].normalize({local_host_id:'a',known_hosts:[],hosts:'local'})).hosts,['a']);
  const request = {task_id:'same', peer:nodes[1].node_id,service:'echo',body:'hello'};
  const replies = await Promise.all([clients[0].send(request),clients[0].send(request)]);
  assert.deepEqual(replies,[{task_id:'same',body:'hello',calls:1},{task_id:'same',body:'hello',calls:1}]);
  await assert.rejects(clients[0].send({...request,body:'different'}));
  assert.equal(calls,1);
  const automatic = {peer:nodes[1].node_id,service:'echo',body:'automatic'};
  assert.deepEqual(await clients[0].send(automatic), await clients[0].send(automatic));
  assert.equal(calls,2);
  console.log('PASS signed roster, owner, peers, fresh loads, normalize, named RPC replay and absent daemon');
} finally {
  await Promise.all(children.map(async child => {
    if (child.exitCode!==null || child.signalCode!==null) return;
    const stopped=once(child,'exit'); child.kill(); await stopped;
  }));
  app.close();
  await rm(base,{recursive:true,force:true});
}
