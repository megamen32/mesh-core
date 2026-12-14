"""Loopback bridge to the image's pinned faster-whisper Python SDK."""
import json
from http.server import BaseHTTPRequestHandler, HTTPServer
from asr import ASR, parse_audio
from faster_whisper import WhisperModel

engine = ASR('/models/small')
engine._model = WhisperModel(engine.model_dir, device='cpu', compute_type='int8',
                             cpu_threads=2, num_workers=1, local_files_only=True)

class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200)
        self.end_headers()

    def do_POST(self):
        try:
            audio, language = parse_audio(self.rfile.read(int(self.headers['Content-Length'])), self.headers['Content-Type'])
            data = json.dumps({'text':engine.transcribe(audio,language)}).encode()
        except ValueError:
            self.send_error(400)
            return
        self.send_response(200)
        self.send_header('Content-Type','application/json')
        self.end_headers()
        self.wfile.write(data)

HTTPServer(('127.0.0.1',11434),Handler).serve_forever()
