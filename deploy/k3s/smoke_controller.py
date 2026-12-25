"""Local launcher smoke with a synthetic identity and no available model workers."""
import json
import os
import secrets
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
from pathlib import Path

from controller import check_ready


def main(binary):
    binary = str(Path(binary).resolve())
    # Never collide with an existing application, and use only loopback in the fixture.
    with socket.socket() as test:
        test.bind(('127.0.0.1', 19000))
    with tempfile.TemporaryDirectory() as working:
        root = Path(working).resolve()
        cfg, run = root / 'config', root / 'run'
        cfg.mkdir(); run.mkdir()
        peer_key = subprocess.check_output(['openssl','genpkey','-algorithm','ED25519','-outform','DER'])
        public_key = subprocess.check_output(['openssl','pkey','-inform','DER','-pubout','-outform','DER'], input=peer_key)[-32:].hex()
        (cfg/'identity.key').write_bytes(secrets.token_bytes(32))
        (cfg/'mesh.json').write_text(json.dumps({'use_n0_public_relays':False,'peers':[{'node_id': public_key,'addresses': ['127.0.0.1:1']}]}))
        (cfg/'executors.json').write_text(json.dumps({'task_max_deadline_s':300,'executors':{}}))
        (cfg/'gateway.json').write_text(json.dumps({'trusted_images':[],'routes':[],
                'chat_task':{'class':'gemma4:text','model':'gemma4:latest','deadline_s':10,'local_nodes':[public_key]},
                'embedding_task':{'class':'embeddings','deadline_s':10,'preference_policy':{'allow_cloud':False,'allow_cold_start':True,'local_nodes':[public_key]}}}))
        env=dict(os.environ,MESH_GATEWAY_TOKEN=secrets.token_hex(16),PYTHONDONTWRITEBYTECODE='1')
        code='from pathlib import Path; import sys; from controller import run; sys.exit(run(Path(sys.argv[1]),Path(sys.argv[2]),sys.argv[3],mesh_bind="127.0.0.1:0"))'
        os.environ['MESH_GATEWAY_TOKEN']=env['MESH_GATEWAY_TOKEN']
        proc=subprocess.Popen([sys.executable,'-c',code,str(cfg),str(run),binary],cwd=Path(__file__).parent,env=env,stdout=subprocess.DEVNULL)
        try:
            end=time.monotonic()+15
            while not check_ready(run):
                assert proc.poll() is None and time.monotonic()<end, 'controller readiness failed'
                time.sleep(.1)
            opener=urllib.request.build_opener(urllib.request.ProxyHandler({}))
            body=json.dumps({'model':'gemma4:latest','messages':[{'role':'user','content':'synthetic'}]}).encode()
            for token,status in [(None,401),(env['MESH_GATEWAY_TOKEN'],503)]:
                headers={'Content-Type':'application/json'}
                if token: headers['Authorization']='Bearer '+token
                req=urllib.request.Request('http://127.0.0.1:19000/v1/chat/completions',data=body,headers=headers)
                try:
                    opener.open(req,timeout=5)
                    raise AssertionError('unexpected inference')
                except urllib.error.HTTPError as error:
                    assert error.code==status,error.code
            print('controller ready; unauthorized request 401; no eligible worker 503')
        finally:
            proc.terminate(); assert proc.wait(timeout=10)==0
            os.environ.pop('MESH_GATEWAY_TOKEN',None)
        assert not list(run.iterdir()), 'controller generation not cleaned up'
        print('controller exits cleanly and removes only its private generation')


if __name__=='__main__':
    main(sys.argv[1])
