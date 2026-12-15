"""Build the isolated CPU fixture from verified local inputs, without downloads."""
import hashlib
import os
from pathlib import Path
import subprocess
import tarfile

root = Path(__file__).resolve().parent
os.chdir(root)
provider = Path(os.environ['CARGO_TARGET_DIR']) / 'debug/provider'
ollama = Path('/usr/local/bin/ollama')
expected = {
    provider: '3b830a62dc5a8018fdf1010781b7df6d5e5e5e41f7cfa90e309c77f727abfa01',
    ollama: 'cd0f8bac72d0441ae75bdb182f1f75a7b8dfa63f2e1d16bc31fa570523b1d7c9',
}
for path, digest in expected.items():
    with path.open('rb') as f:
        h = hashlib.sha256()
        for block in iter(lambda: f.read(1024 * 1024), b''):
            h.update(block)
        if h.hexdigest() != digest:
            raise RuntimeError(f'input digest mismatch: {path}')
base = subprocess.check_output(['docker', 'image', 'inspect', '--format', '{{.Id}}', 'telegramauto-media:staging-20261003-03'], text=True).strip()
if base != 'sha256:dba3b6bd3b0d7ec9bda37b199466bbd5d366d792f52f15fbff8dc65ccdb5b4cc':
    raise RuntimeError('base image digest mismatch')
process = subprocess.Popen(['docker', 'buildx', 'build', '--builder', 'default', '--load', '--network=none', '-q', '-t', 'mesh-provider:qwen-fixture-5c109dc-cpu', '-'], stdin=subprocess.PIPE)
with tarfile.open(fileobj=process.stdin, mode='w|gz', format=tarfile.GNU_FORMAT) as archive:
    archive.add(provider, 'provider')
    archive.add('speech.py', 'speech.py')
    archive.add(ollama, 'ollama')
    for path in Path('/usr/local/lib/ollama').iterdir():
        if path.is_file() or path.is_symlink():
            archive.add(path, 'ollama-lib/' + path.name, recursive=False)
    archive.add('Dockerfile.qwen-cpu', 'Dockerfile')
process.stdin.close()
if process.wait():
    raise SystemExit('image build failed')
