import assert from 'node:assert/strict';
import {execFileSync, spawn} from 'node:child_process';
import {once} from 'node:events';
import {mkdtempSync, mkdirSync, writeFileSync, readFileSync, rmSync} from 'node:fs';
import net from 'node:net';
import {createInterface} from 'node:readline';
import {duplexPair} from 'node:stream';
import tls from 'node:tls';
import {createSocket} from 'node:dgram';
import {tmpdir} from 'node:os';
import {setTimeout as sleep} from 'node:timers/promises';
import {MeshCoreClient} from '../bindings/node/client.mjs';

const base = mkdtempSync(tmpdir()+'/entry-');
const run = (bin,...args)=>execFileSync(bin,args,{encoding:'utf8'}).trim();
const roster = (...args)=>run(process.env.MESH_ROSTER,...args);
const children=[], apps=[], nodes=[], host='127.0.0.1', name='entry.test';
let endpoint, slow;
async function until(check) {
  for(let i=0;i<200;i++) { if(await check()) return; await sleep(100); }
  assert.fail(String(check));
}
try {
  const pub=roster('keygen','--key',base+'/domain');
  for(const [i,role] of ['candidate','candidate','standby','future','future'].entries()) {
    mkdirSync(`${base}/${i}`,{mode:0o700});
    const udp=createSocket('udp4'); udp.bind(0,host); await once(udp,'listening');
    nodes.push({node_id:roster('keygen','--key',`${base}/${i}/node.key`),name:String(i),priority:i,
      roles:[role],addrs_hint:[host+':'+udp.address().port]});
    udp.close();
  }
  writeFileSync(base+'/draft',JSON.stringify({domain_id:'entry',version:1,issued_at_hlc:{physical_ms:1,logical:0},ordered_roles:['primary'],nodes}));
  writeFileSync(base+'/signed',roster('sign',base+'/draft','--key',base+'/domain'));
  const configs=nodes.map((n,i)=>run(process.env.MESHD,'init-config',base+'/signed',pub,`${base}/${i}/core.sock`,`${base}/${i}`));
  if(!process.argv.includes('--roster-only')) await exercise(configs);
} finally {
  for(const child of children) child.kill();
  endpoint?.close();
  slow?.close();
  for(const s of apps) s.close();
  rmSync(base,{recursive:true,force:true});
}

async function exercise(configs) {
  const reserve=net.createServer().listen(0,host); await once(reserve,'listening');
  const port=reserve.address().port; reserve.close();
  const observerReserve=net.createServer().listen(0,host); await once(observerReserve,'listening');
  const observerPort=observerReserve.address().port; observerReserve.close();
  slow=net.createServer(()=>{}).listen(0,host); await once(slow,'listening');
  const key=base+'/key',cert=base+'/cert';
  run('openssl','req','-x509','-newkey','ec','-pkeyopt','ec_paramgen_curve:prime256v1','-nodes','-keyout',key,'-out',cert,'-subj',`/CN=${name}`,'-addext',`subjectAltName=DNS:${name}`);
  const ca=readFileSync(cert), marker='PRIVATE-APPLICATION-BODY';
  const records=[], seen=[];
  endpoint=tls.createServer({key:readFileSync(key),cert:ca,SNICallback(site,cb){seen.push(site);cb(null,null);}}).listen(0,host);
  await once(endpoint,'listening');
  for(const [i,n] of nodes.entries()) {
    const app=tls.createServer({key:readFileSync(key),cert:ca},s=>{
      s.on('error',()=>{}); s.once('data',data=>{assert.equal(data.toString(),marker);s.write(String(i));});
    });
    const server=net.createServer(s=>{
      s.on('error',()=>{});
      let bytes=Buffer.alloc(0);
      s.on('data',function header(chunk){
        bytes=Buffer.concat([bytes,chunk]); const end=bytes.indexOf(10); if(end<0)return;
        s.off('data',header);
        const meta=JSON.parse(bytes.subarray(0,end)); assert.equal(meta.site,name);
        if(meta.probe) return setTimeout(()=>s.end('OK\n'),1500);
        assert.match(meta.client,/^127\.0\.0\.1:/);
        // TLS must consume the buffered ClientHello before the raw socket resumes.
        s.pause(); s.unshift(bytes.subarray(end+1)); app.emit('connection',s);
      });
    }).listen(`${base}/${i}/app`); apps[i]=server; await once(server,'listening');
    const addresses=`["${host}:${port}","${host}:${endpoint.address().port}","${host}:${slow.address().port}"]`;
    const entry=i===3?`\n[https_entry]\nlisten="${host}:${port}"\nservice="web"\nsites=["${name}"]\nnodes=${JSON.stringify(nodes.slice(0,3).map(x=>x.node_id))}\naddresses=${addresses}`:i===4?`\n[https_entry]\nservice="web"\nsites=["${name}"]\naddresses=${addresses}`:'';
    writeFileSync(`${base}/${i}/config`,`max_streams=512\nbind_addr="${n.addrs_hint[0]}"\n`+configs[i].replace('use_n0_public_relays = true','use_n0_public_relays = false')+`\n[stream_services]\nweb="${base}/${i}/app"`+entry);
    const child=spawn(process.env.MESHD,['--config',`${base}/${i}/config`],{stdio:['ignore','pipe','pipe']});
    children.push(child);
    for(const input of [child.stdout,child.stderr])
      createInterface({input}).on('line',line=>console.error(`[meshd ${i}] ${line}`));
    child.on('exit',(code,signal)=>console.error(`[meshd ${i}] exit ${signal ?? code}`));
  }
  const client=new MeshCoreClient(`${base}/3/core.sock`);
  await until(async()=>{const s=await client.status();return s?.https_entry?.healthy?.length===3 && s.owner_node_id===nodes[0].node_id;});
  const observer=new MeshCoreClient(`${base}/4/core.sock`);
  await until(async()=>{try {const s=await observer.status();return s?.https_entry?.external?.length===3 && !s.https_entry.listening;} catch {return false;}});
  const noListener=net.connect(observerPort,host);
  await assert.rejects(once(noListener,'connect'));
  // SO_LINGER=0 closes with a reset, not a FIN, like a vanished client.
  const vanished=spawn('python3',['-c',`import socket,struct,time;s=socket.socket();s.setsockopt(socket.SOL_SOCKET,socket.SO_LINGER,struct.pack('ii',1,0));s.connect(('${host}',${port}));time.sleep(1);s.close()`],{stdio:'ignore'});
  children.push(vanished);
  await until(async()=> (await client.status()).https_entry.outgoing_buffer_bytes===2*8192);
  await once(vanished,'exit');
  await until(async()=> (await client.status()).https_entry.outgoing_buffer_bytes===0);
  async function open(expected,servername=name){
    // A second TCP hop costs 600 extra descriptors for the 300 held clients.
    const [socket,tap]=duplexPair();
    const upstream=net.connect(port,host);
    upstream.on('error',err=>socket.destroy(err));
    socket.on('close',()=>{tap.destroy(); upstream.destroy();});
    for(const stream of [tap,upstream]) stream.on('data',b=>records.push(b));
    tap.pipe(upstream).pipe(tap);
    const s=tls.connect({socket,servername,ca}); s.on('error',()=>{});
    s.on('close',()=>socket.destroy());
    await once(s,'secureConnect'); s.write(marker); assert((Array.isArray(expected)?expected:[expected]).includes(Number((await once(s,'data'))[0])));return s;
  }
  for(const servername of ['other.test','']) {
    const rejected=tls.connect({host,port,servername,rejectUnauthorized:false});
    await assert.rejects(once(rejected,'secureConnect'));
  }
  const held=await Promise.all(Array.from({length:512},()=>open([0,1,2])));
  assert(held.every(s=>!s.destroyed));
  assert(!Buffer.concat(records).includes(marker));
  assert.equal((await client.status()).https_entry.outgoing_buffer_bytes,512*2*8192);
  await sleep(3500);
  let state=(await client.status()).https_entry;
  assert.equal(state.healthy.length,3);
  assert.equal(state.outgoing_buffer_bytes,512*2*8192);
  assert(state.buffer_limit_bytes>0 && state.buffer_limit_bytes<=40_000_000);
  held.forEach(s=>s.destroy());
  await until(async()=> (await client.status()).https_entry.outgoing_buffer_bytes===0);
  await until(async()=> (await client.status()).https_entry.external.length===3);
  state=(await client.status()).https_entry;
  assert(seen.includes(name));
  assert(state.external.every(r=>r.ok===false && r.elapsed_ms>=0)); // untrusted test CA
  assert(state.external.some(r=>r.address===`${host}:${slow.address().port}` && r.elapsed_ms>=5500));
  children[0].kill('SIGKILL'); await once(children[0],'exit');
  (await open(1)).destroy();
  apps[1].close(); await until(async()=> (await client.status()).https_entry.healthy.length===1);
  (await open(2)).destroy(); apps[2].close();
  await until(async()=> !(await client.status()).https_entry.listening);
  await assert.rejects(once(net.connect(port,host),'connect'),{code:'ECONNREFUSED'});
}
