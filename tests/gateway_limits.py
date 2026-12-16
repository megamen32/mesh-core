"""Integration (normally 3s, max 30s): configured HTTP body and deadline, no replay."""
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
from threading import Thread
import time


seen = []


class Sink(BaseHTTPRequestHandler):
    def do_POST(self):
        left = int(self.headers['content-length'])
        seen.append(left)
        while left:
            data = self.rfile.read(min(left, 65536))
            if not data:
                return
            left -= len(data)
        if self.path == '/slow':
            time.sleep(2)
        self.send_response(204)
        self.end_headers()


def request(address, path, size):
    client = HTTPConnection(address, timeout=15)
    try:
        client.putrequest('POST', path)
        client.putheader('Authorization', 'Bearer fixture')
        client.putheader('Content-Length', str(size))
        client.endheaders()
        if size <= cap:
            while size:
                chunk = min(65536, size)
                client.send(bytes(chunk))
                size -= chunk
        return client.getresponse().status
    finally:
        client.close()


with tempfile.TemporaryDirectory() as tmp, ThreadingHTTPServer(('127.0.0.1', 0), Sink) as sink:
    Thread(target=sink.serve_forever, daemon=True).start()
    for cap, seconds in [(100 << 20, 300), (12345, 1)]:
        adapter = dict(endpoint=f'127.0.0.1:{sink.server_port}',
                       bindings=[dict(method='POST', path=p) for p in ['/echo', '/slow']])
        cfg = Path(tmp) / 'gateway.json'
        cfg.write_text(json.dumps(dict(listen='127.0.0.1:0', routes=[], adapters=[adapter],
                                       trusted_images=[], max_request_bytes=cap, timeout_s=seconds)))
        with subprocess.Popen([sys.argv[1], '--gateway', cfg], stdout=subprocess.PIPE, text=True,
                              env=dict(os.environ, MESH_GATEWAY_TOKEN='fixture')) as proc:
            try:
                address = proc.stdout.readline().strip()
                assert address, 'gateway rejected configurable limits'
                assert request(address, '/echo', cap) == 204
                assert request(address, '/echo', cap + 1) == 413
                if seconds == 1:
                    assert request(address, '/slow', 1) == 504
            finally:
                proc.terminate()
    assert seen == [100 << 20, 12345, 1], seen
    sink.shutdown()
    print('Exact limits accepted, +1 rejected, configured timeout returned 504; no replay')
