"""Opt-in VideoClient canary against the retained loopback mesh fixture."""
import hashlib
import json
import os
from pathlib import Path
import secrets
import socket
import subprocess
import sys
import tempfile
import time

from video_client import VideoClient


binary, root, attempt, reference, *resume = sys.argv[1:]
assert attempt.isalnum()
root = Path(root)
log = root / 'avd-native.log'
offset = log.stat().st_size
source = Path(reference)
paths = ['/api/v1/jobs/{id}', '/api/v1/artifacts/{id}',
         '/api/v1/artifacts/{id}/content', '/api/v1/artifacts/{id}/content/{filename}']
bindings = [dict(method='GET', path=p) for p in paths]
bindings.append(dict(method='POST', path='/api/v1/jobs/download'))
adapter = '127.0.0.1:18434'
config = dict(listen='127.0.0.1:0', routes=[], trusted_images=[],
              adapters=[dict(endpoint=adapter, bindings=bindings)])
token = secrets.token_urlsafe(32)
with tempfile.TemporaryDirectory(dir=os.environ['XDG_RUNTIME_DIR']) as tmp:
    cfg = Path(tmp) / 'gateway.json'
    cfg.write_text(json.dumps(config))
    gateway = subprocess.Popen([binary, '--gateway', cfg], stdout=subprocess.PIPE,
                               env={'MESH_GATEWAY_TOKEN': token}, text=True)
    ingress = None
    try:
        upstream = gateway.stdout.readline().strip()
        assert upstream.startswith('127.0.0.1:')
        with socket.socket() as sock:
            sock.bind(('127.0.0.1', 0))
            public = f'127.0.0.1:{sock.getsockname()[1]}'
        # Emulate stable ingress; client never receives the internal credential.
        nginx = Path(tmp) / 'nginx.conf'
        nginx.write_text(f'''daemon off; master_process off; pid {tmp}/pid; error_log stderr;
events {{ worker_connections 32; }}
http {{ access_log {tmp}/access; server {{ listen {public}; location / {{
proxy_pass http://{upstream}; proxy_next_upstream off;
proxy_set_header Authorization "Bearer {token}";
sub_filter_types application/json; sub_filter_once off;
sub_filter 'http://{adapter}/api/' 'http://{public}/api/';
}} }} }}''')
        ingress = subprocess.Popen(['nginx', '-p', tmp, '-c', nginx])
        deadline = time.monotonic() + 5
        while not (Path(tmp) / 'pid').exists():
            assert ingress.poll() is None and time.monotonic() < deadline
            time.sleep(.02)
        client = VideoClient('http://' + public, poll_interval=.5)
        if resume:
            job_id, = resume
        else:
            job_id = client.submit_download('http://127.0.0.1:18432/mesh.mp4?qa=' + attempt, force=True).id
            print('accepted', job_id, flush=True)
        job = client.wait_for_job(job_id)
        artifact = client.get_artifact(job.result['artifact']['id'] if 'artifact' in job.result else job.result['artifact_id'])
        assert artifact.content_url.startswith(f'http://{public}/api/v1/artifacts/{artifact.id}/content')
        data = client.get_artifact_content_from_artifact(artifact)
        stored, = [p for p in (root / 'artifacts').rglob('*.mp4') if p.name == artifact.filename]
        assert stored != source and data == stored.read_bytes() == source.read_bytes() and len(data) == artifact.size
        calls = log.read_bytes()[offset:].decode()
        assert calls.count('avd POST /api/v1/jobs/download') == (0 if resume else 1)
        assert f'avd GET /api/v1/jobs/{job.id}' in calls
        assert f'avd GET /api/v1/artifacts/{artifact.id}/content' in calls
        print(job.status, artifact.mime_type, len(data), hashlib.sha256(data).hexdigest())
    finally:
        if ingress is not None:
            ingress.terminate()
            ingress.wait(timeout=10)
        gateway.terminate()
        gateway.wait(timeout=10)
