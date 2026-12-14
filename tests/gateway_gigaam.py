"""Opt-in Linux SDK canary: one transcription through an existing mesh adapter."""
import json
import os
from pathlib import Path
import secrets
import subprocess
import sys
import io
import wave
import time

from openai import OpenAI


def config_file(data):
    fd = os.memfd_create('mesh-qa')
    os.write(fd, json.dumps(data).encode())
    return f'/proc/{os.getpid()}/fd/{fd}'


binary, endpoint, image, audio, metrics, mode = sys.argv[1:]
assert mode in ('json', 'sse')
manifest = json.loads(Path('src/providers/manifests/stt.json').read_text())
manifest.update({'class': 'gigaam-v3', 'revision': '78820d101fae67b5b47856e953b9ba43ccc071ba', 'image': image})
manifest['api'].update(models=['gigaam-v3'], readiness_path='/health')
config = config_file(dict(listen='127.0.0.1:0', trusted_images=[image],
                          routes=[dict(manifest=config_file(manifest), endpoint=endpoint)]))
token = secrets.token_urlsafe(32)
gateway = subprocess.Popen([binary, '--gateway', config], stdout=subprocess.PIPE,
                           env=dict(os.environ, MESH_GATEWAY_TOKEN=token), text=True)
try:
    address = gateway.stdout.readline().strip()
    assert address.startswith('127.0.0.1:')
    client = OpenAI(base_url=f'http://{address}/v1', api_key=token, max_retries=0, timeout=80)
    models = [m.id for m in client.models.list()]
    print('catalog:', models)
    assert models == ['gigaam-v3']
    data = io.BytesIO()
    with wave.open(audio, 'rb') as wav, wave.open(data, 'wb') as out:
        out.setparams(wav.getparams())
        out.writeframes(wav.readframes(wav.getnframes()))
        out.writeframes(bytes(wav.getsampwidth()*wav.getnchannels()*(1600 if mode=='json' else 3200)))
    before = Path(metrics).stat().st_size
    result = client.audio.transcriptions.create(model='gigaam-v3', file=('qa.wav',data.getvalue(),'audio/wav'), language='ru', response_format='json', stream=mode=='sse')
    if mode=='sse':
        events=list(result)
        print('events:',[e.type for e in events])
        assert events[-1].type=='transcript.text.done' and all(e.type=='transcript.text.delta' for e in events[:-1])
        text=events[-1].text
        assert ''.join(''.join(e.delta for e in events[:-1]).split())==''.join(text.split())
    else:
        text=result.text
    print('transcript:',text)
    assert text.strip()
    deadline=time.monotonic()+3
    while Path(metrics).stat().st_size==before and time.monotonic()<deadline:
        time.sleep(.05)
    rows=[json.loads(line) for line in Path(metrics).read_bytes()[before:].splitlines()]
    print('provider:',[{k:r[k] for k in ('served_model','model_substituted','success','computed_chunks','resumed_chunks','ts')} for r in rows])
    assert len(rows)==1 and rows[0]['success'] and rows[0]['served_model']=='gigaam-v3' and not rows[0]['model_substituted']
finally:
    gateway.terminate()
    gateway.wait(timeout=10)
