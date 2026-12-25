#!/usr/bin/env python3
import argparse,os,pathlib,signal,socket,time
p=argparse.ArgumentParser()
p.add_argument('--private-dir',required=True)
p.add_argument('--profile-id',required=True)
p.add_argument('--broker-port',required=True)
args=p.parse_args()
root=pathlib.Path(args.private_dir)
marker=root/'generation'
marker.write_text(args.profile_id+'\n')
marker.chmod(0o600)
path=root/'gigaam.sock'
listener=socket.socket(socket.AF_UNIX)
listener.bind(str(path))
listener.listen()
path.chmod(0o600)
def stop(*_):
    listener.close()
    path.unlink(missing_ok=True)
    raise SystemExit(0)
signal.signal(signal.SIGTERM,stop)
signal.signal(signal.SIGALRM,stop)
signal.alarm(30)
while True:
    time.sleep(0.05)
