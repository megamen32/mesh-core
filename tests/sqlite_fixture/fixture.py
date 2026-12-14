"""Isolated HTTP fixture for the Rust writer lifecycle test."""
import http.server
import signal
import sqlite3
import sys


class Handler(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        value = db.execute('select v from item').fetchone()[0]
        self.send_response(200)
        self.end_headers()
        self.wfile.write(value.encode())

    def do_POST(self):
        assert self.path == '/write'
        db.execute("update item set v='updated'")
        db.commit()
        self.do_GET()


signal.signal(signal.SIGTERM, lambda *_: sys.exit(0))
db = sqlite3.connect('file:/data/state.db?mode=rw', uri=True)
try:
    http.server.HTTPServer(('0.0.0.0', 8080), Handler).serve_forever()
finally:
    db.close()
