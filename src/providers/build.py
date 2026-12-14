"""Build a local QA image from the Rust binary, without model or credential files."""
import os, pathlib, subprocess, sys, tarfile
root = pathlib.Path(__file__).resolve().parent
os.chdir(root)
kind = sys.argv[1]
assert kind in ('ocr','media')
def build():
    target=root.parents[1]/'target/provider'
    subprocess.run(['cargo','build','--locked','-j2','--target-dir',target],check=True)
    cmd = ['docker','build','-q','--network=default','-t','mesh-provider:'+kind+'-rust-qa','-']
    if kind=='media':
        base=subprocess.check_output(['docker','image','inspect','--format','{{.Id}}','telegramauto-media:staging-20261003-03'],text=True).strip()
        if base!='sha256:dba3b6bd3b0d7ec9bda37b199466bbd5d366d792f52f15fbff8dc65ccdb5b4cc':
            raise RuntimeError('unverified ASR base image')
    with subprocess.Popen(cmd,stdin=subprocess.PIPE) as p:
        with tarfile.open(fileobj=p.stdin,mode='w|gz',format=tarfile.GNU_FORMAT) as t:
            t.add(target/'debug/provider','provider')
            t.add('Dockerfile.'+kind,'Dockerfile')
            if kind=='media': t.add('speech.py','speech.py')
        p.stdin.close()
        sys.exit(p.wait())
build()
