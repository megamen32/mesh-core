"""Own one private scheduler/gateway generation in a K3s controller pod."""
import argparse
import json
import os
import shutil
import signal
import socket
import subprocess
import tempfile
import time
import urllib.request
from pathlib import Path


GATEWAY = '127.0.0.1:19000'


def require(condition, why):
    if not condition:
        raise ValueError(why)


def validate_config(mesh, executor, gateway):
    require(mesh.get('use_n0_public_relays') is False and not mesh.get('relays')
            and not mesh.get('relay_only'), 'local controller requires direct peers')
    require(not mesh.get('jobs') and not mesh.get('executors') and not executor.get('executors')
            and not executor.get('job_state_dir'), 'controller is scheduler-only, not a local execution or durable-job owner')
    peers = {p['node_id'] for p in mesh.get('peers', []) if not p.get('relay_url')}
    require(bool(peers), 'no enrolled direct mesh peers')
    require(not gateway.get('routes') and not gateway.get('adapters'), 'static or fallback providers are not allowed')
    require(gateway.get('listen', GATEWAY) == GATEWAY, 'gateway must remain private to the pod')
    timeout = gateway.get('timeout_s', 300)
    require(type(timeout) is int and 1 <= timeout <= 900, 'invalid gateway timeout')
    limit = gateway.get('max_request_bytes', 100 * 1024 * 1024)
    require(type(limit) is int and 1 <= limit <= 100 * 1024 * 1024, 'invalid gateway body limit')
    chat = gateway.get('chat_task') or {}
    embedding = gateway.get('embedding_task') or {}
    policy = embedding.get('preference_policy') or {}
    require(chat.get('class') == 'gemma4:text' and chat.get('model') == 'gemma4:latest', 'exact Gemma text route required')
    require(embedding.get('class') == 'embeddings' and policy.get('allow_cloud') is False
            and policy.get('allow_cold_start') is True, 'local-only on-demand embedding route required')
    stt = gateway.get('stt_task')
    require(not gateway.get('stt_nodes'), 'static STT providers are not allowed')
    if stt is not None:
        require(isinstance(stt, dict) and stt.get('class') == 'stt:gigaam-v3'
                and stt.get('model') == 'gigaam-v3', 'exact GigaAM route required')
    for nodes in (chat.get('local_nodes'), policy.get('local_nodes'), *([stt.get('local_nodes')] if stt is not None else [])):
        require(isinstance(nodes, list) and 1 <= len(nodes) <= 128 and len(set(nodes)) == len(nodes)
                and set(nodes) <= peers, 'route must use only enrolled direct local peers')
    for task in (chat, embedding, *([stt] if stt is not None else [])):
        deadline = task.get('deadline_s')
        require(type(deadline) is int and 1 <= deadline <= timeout
                and deadline <= executor.get('task_max_deadline_s', 300), 'task deadline outside scheduler budget')


def read_json(path):
    return json.loads(path.read_text())


def private_json(path, value):
    path.write_text(json.dumps(value))
    path.chmod(0o600)


def check_ready(run_dir, address=GATEWAY):
    try:
        marker = read_json(run_dir / 'ready.json')
        with socket.socket(socket.AF_UNIX) as probe:
            probe.settimeout(1)
            probe.connect(marker['socket'])
        request = urllib.request.Request('http://' + address + '/v1/models', headers={
            'Authorization': 'Bearer ' + os.environ['MESH_GATEWAY_TOKEN']})
        with urllib.request.build_opener(urllib.request.ProxyHandler({})).open(request, timeout=1) as response:
            return response.status == 200 and isinstance(json.load(response).get('data'), list)
    except (OSError, ValueError, KeyError):
        return False


def terminate(child, grace):
    if child is None or child.poll() is not None:
        return
    child.terminate()
    try:
        child.wait(timeout=grace)
    except subprocess.TimeoutExpired:
        child.kill()
        child.wait()


def run(config_dir, run_dir, binary, mesh_bind='0.0.0.0:17668'):
    token = os.environ.get('MESH_GATEWAY_TOKEN', '')
    require(bool(token) and all(33 <= ord(c) <= 126 for c in token), 'gateway token missing or invalid')
    mesh = read_json(config_dir / 'mesh.json')
    executor = read_json(config_dir / 'executors.json')
    gateway = read_json(config_dir / 'gateway.json')
    validate_config(mesh, executor, gateway)
    key = (config_dir / 'identity.key').read_bytes()
    require(len(key) == 32, 'expected existing 32-byte mesh identity')
    private = Path(tempfile.mkdtemp(prefix='generation-', dir=run_dir)).resolve()
    private.chmod(0o700)
    scheduler = ingress = None
    stop = False
    marker = run_dir / 'ready.json'
    def request_stop(*_):
        nonlocal stop
        stop = True
    signal.signal(signal.SIGTERM, request_stop)
    signal.signal(signal.SIGINT, request_stop)
    try:
        identity = private / 'identity.key'
        identity.write_bytes(key)
        identity.chmod(0o600)
        sock = private / 'core.sock'
        mesh['key_path'] = str(identity)
        mesh['bind_addr'] = mesh_bind
        gateway['listen'] = GATEWAY
        gateway['job_socket'] = str(sock)
        private_json(private / 'mesh.json', mesh)
        private_json(private / 'executors.json', executor)
        private_json(private / 'gateway.json', gateway)
        scheduler_env = dict(os.environ)
        scheduler_env.pop('MESH_GATEWAY_TOKEN', None)
        scheduler = subprocess.Popen([binary, '--socket', str(sock), '--config', str(private / 'executors.json'),
                                      '--mesh-config', str(private / 'mesh.json')], env=scheduler_env)
        deadline = time.monotonic() + 30
        while not sock.is_socket() and not stop:
            require(scheduler.poll() is None and time.monotonic() < deadline, 'scheduler did not become ready')
            time.sleep(0.1)
        if stop:
            return 0
        ingress = subprocess.Popen([binary, '--gateway', str(private / 'gateway.json')])
        temporary = private / 'ready.json'
        private_json(temporary, {'socket': str(sock)})
        temporary.replace(marker)
        while not stop:
            require(scheduler.poll() is None and ingress.poll() is None, 'controller child exited')
            time.sleep(0.25)
        return 0
    finally:
        # The gateway stops admission and drains while the scheduler stays available.
        try:
            if marker.exists() and read_json(marker).get('socket') == str(private / 'core.sock'):
                marker.unlink()
        except (OSError, ValueError):
            pass
        terminate(ingress, gateway.get('timeout_s', 300) + 2)
        terminate(scheduler, 5)
        shutil.rmtree(private)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--ready', action='store_true')
    parser.add_argument('--run-dir', type=Path, default=Path('/run/meshcompute'))
    parser.add_argument('--config-dir', type=Path, default=Path('/etc/meshcompute'))
    parser.add_argument('--binary', default='/usr/local/bin/mesh-core-service')
    args = parser.parse_args()
    if args.ready:
        return 0 if check_ready(args.run_dir) else 1
    return run(args.config_dir, args.run_dir, args.binary)


if __name__ == '__main__':
    raise SystemExit(main())
