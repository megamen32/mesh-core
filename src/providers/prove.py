"""Run bounded isolated SDK probes against the two operator-built QA images."""
import json, os, pathlib, subprocess as sp, sys, time, urllib.request, uuid

os.chdir(pathlib.Path(__file__).parent)
workload = sys.argv[1]
model,ram = {'ocr':('ocr',1),'stt:faster-whisper':('whisper-1',3),'embeddings':('embedding-default',17),'gemma4:text':('gemma4:latest',18),'gemma4:vision':('gemma4:latest',18)}[workload]
name = 'mesh-proof-'+uuid.uuid4().hex[:12]
manifest = next(m for m in (json.loads(p.read_text()) for p in pathlib.Path('manifests').glob('*.json')) if m['class']==workload)
image = manifest['image']
def docker(*args):
    return sp.check_output(['docker',*args],text=True).strip()

mounts = []
if workload=='stt:faster-whisper':
    mounts = [os.environ.get('QA_WHISPER_SMALL','/var/lib/telegramauto-quorum/media-stage-v1/small')+':/models/small:ro']
elif workload!='ocr':
    store = os.environ.get('QA_OLLAMA_MODELS','/srv/embeddings/models')
    mounts = [store+':/models:ro','/usr/local/bin/ollama:/usr/local/bin/ollama:ro','/usr/local/lib/ollama:/usr/local/lib/ollama:ro']
args = ['--pull=never','--read-only','--cap-drop=ALL','--security-opt=no-new-privileges','--tmpfs','/tmp:rw,size=128m','--cpus=2','--pids-limit=512',f'--memory={ram}g',f'--memory-swap={ram}g','-e','WORKLOAD='+workload]
args += ['--ulimit','core=0:0','-e','MODEL_REVISION='+manifest['revision']]
if workload=='embeddings' or workload.startswith('gemma4:'):
    # Keep CPU inference from spawning one thread per physical host core.
    cores = {'gemma4:vision':16, 'gemma4:text':6}.get(workload,2)
    args[args.index('--cpus=2')] = f'--cpus={cores}'
    args += ['--cpuset-cpus='+','.join(map(str,sorted(os.sched_getaffinity(0))[:cores]))]
    args += ['-e','HOME=/tmp','-e','OLLAMA_MODELS=/models','-e','OLLAMA_NUM_PARALLEL=1','-e','OLLAMA_CONTEXT_LENGTH=4096','-e','GOMAXPROCS=2']
for mount in mounts:
    args += ['--mount','type=bind,src='+mount.split(':')[0]+',dst='+mount.split(':')[1]+',readonly']
cid = docker('run','-d','--name',name,*args,'-p','127.0.0.1::8080',image)
try:
    port = int(docker('port',cid,'8080/tcp').split(':')[-1])
    url = f'http://127.0.0.1:{port}'
    deadline = time.monotonic()+360
    while True:
        try:
            state=json.load(urllib.request.urlopen(url+'/readyz',timeout=2))
            assert state['class']==workload and state['ready'] and state['revision']==manifest['revision']
            break
        except OSError:
            if time.monotonic()>deadline or docker('inspect','--format','{{.State.Running}}',cid)!='true':
                raise
            time.sleep(2)
    print(name,cid[:12],state,flush=True)
    sp.run([sys.executable,'sdk.py',url+'/v1',model,workload.split(':')[-1],*sys.argv[2:]],check=True,timeout=650)
    assert docker('inspect','--format','{{.Id}}',name)==cid
    print('same container',cid[:12],flush=True)
except BaseException:
    print('container state:', docker('inspect','--format','{{.State.Status}} {{.State.ExitCode}} oom={{.State.OOMKilled}}',cid))
    logs=sp.run(['docker','logs',cid],stdout=sp.PIPE,stderr=sp.STDOUT,text=True).stdout.splitlines()
    print('\n'.join([s[:300] for s in logs if any(k in s.lower() for k in ('error','failed','fatal','panic','denied','signal'))][:10]+logs[-3:]))
    raise
finally:
    docker('rm','-f',cid)
