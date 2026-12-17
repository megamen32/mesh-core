"""Integration: adapter deadline and cancellation on downstream disconnect/timeout."""
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
from threading import Event, Thread
import time


def run_case(binary, disconnect, streaming=False):
    listener = socket.create_server(('127.0.0.1', 0))
    accepted = Event()
    closed = Event()
    headers = []

    def adapter():
        conn, _ = listener.accept()
        conn.settimeout(4)
        with conn:
            data = b''
            while b'\r\n\r\n' not in data:
                data += conn.recv(4096)
            headers.append(data.decode('ascii').lower())
            if streaming:
                conn.sendall(b'HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nContent-Type: text/plain\r\n\r\n1\r\nx\r\n')
            accepted.set()
            try:
                while conn.recv(4096):
                    pass
                closed.set()
            except TimeoutError:
                pass

    thread = Thread(target=adapter, daemon=True)
    thread.start()
    with tempfile.TemporaryDirectory() as tmp:
        config = Path(tmp) / 'gateway.json'
        config.write_text(json.dumps({'listen': '127.0.0.1:0', 'routes': [], 'trusted_images': [],
                                      'timeout_s': 2, 'adapters': [{'endpoint': '127.0.0.1:%s' % listener.getsockname()[1],
                                      'bindings': [{'method': 'POST', 'path': '/test'}]}]}))
        with subprocess.Popen([binary, '--gateway', config], stdout=subprocess.PIPE, text=True,
                              env=dict(os.environ, MESH_GATEWAY_TOKEN='fixture')) as proc:
            try:
                host, port = proc.stdout.readline().strip().split(':')
                client = socket.create_connection((host, int(port)), timeout=4)
                start = time.time()
                client.sendall(b'POST /test HTTP/1.1\r\nHost: local\r\nAuthorization: Bearer fixture\r\nContent-Length: 0\r\n\r\n')
                assert accepted.wait(3), 'adapter did not receive request'
                deadline = next(line for line in headers[0].split('\r\n') if line.startswith('x-mesh-deadline-unix-ms:'))
                assert start + 1 <= int(deadline.split(':', 1)[1]) / 1000 <= start + 3, deadline
                if disconnect:
                    if streaming:
                        assert b'200' in client.recv(4096)
                    client.close()
                else:
                    assert b'504' in client.recv(4096)
                    client.close()
                assert closed.wait(1), 'adapter connection was not aborted'
            finally:
                proc.terminate()
                proc.wait(timeout=5)
    listener.close()
    thread.join(timeout=1)


run_case(sys.argv[1], True)
run_case(sys.argv[1], True, streaming=True)
run_case(sys.argv[1], False)
print('deadline header, disconnect abort, and timeout abort verified')
