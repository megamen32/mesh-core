"""One lost network path must not change the coordinator while a relay works.

Three meshd run in three network namespaces behind one bridge, with a relay on
the bridge. Node 0 then loses direct UDP several times. The others must keep it
alive over the relay. A second case stops node 0 and starts it at once on
another port, as an update does: its services must answer again within seconds
and nobody may count it as lost. A third case kills node 0 and starts it later:
the peers must hear it without waiting for the old connection to expire.

sudo python3 tests/relay_handover.py MESHD_BIN_DIR IROH_RELAY
"""
import json
import os
from pathlib import Path
import socket
import subprocess as sp
import sys
from tempfile import TemporaryDirectory
import threading
import time

BIN, RELAY = Path(sys.argv[1]).resolve(strict=True), Path(sys.argv[2]).resolve(strict=True)
ROUNDS, OBSERVE = 3, 20
# A planned restart: how soon a service answers again. The old path alone takes 5 s to expire.
RESTARTED = 3
# The relay is reached through this proxy. A slow one tells the two paths apart by
# the round trip; a relay next to the nodes is the harder case for the handover.
RELAY_DELAYS = (0, .04)
RELAY_PROXY = '''
import asyncio
import sys
delay = float(sys.argv[1])
async def pump(reader, writer):
    loop = asyncio.get_running_loop()
    while data := await reader.read(65536):
        loop.call_later(delay, writer.write, data)
    loop.call_later(delay, writer.close)
async def serve(reader, writer):
    relay_reader, relay_writer = await asyncio.open_connection('127.0.0.1', 3341)
    await asyncio.gather(pump(reader, relay_writer), pump(relay_reader, writer), return_exceptions=True)
async def main():
    await (await asyncio.start_server(serve, '0.0.0.0', 3340)).serve_forever()
asyncio.run(main())
'''
TAG = f'mh{os.getpid() % 100000}'


def sh(*command, **options):
    return sp.run([str(part) for part in command], check=True, **options)


def inside(name, *command):
    return ['ip', 'netns', 'exec', name, *map(str, command)]


def ask(directory, method, path, body=b'', timeout=3):
    with socket.socket(socket.AF_UNIX) as client:
        client.settimeout(timeout)
        client.connect(str(directory / 'core.sock'))
        client.sendall(f'{method} {path} HTTP/1.1\r\nHost: mesh\r\nContent-Type: application/json\r\nContent-Length: {len(body)}\r\nConnection: close\r\n\r\n'.encode() + body)
        data = b''
        while chunk := client.recv(65536):
            data += chunk
    return json.loads(data.split(b'\r\n\r\n', 1)[1])


def status(directory):
    return ask(directory, 'GET', '/v1/status')


def serve_echo(path):
    """The application behind node 0. It outlives the daemon."""
    listener = socket.socket(socket.AF_UNIX)
    listener.bind(str(path))
    listener.listen()

    def loop():
        while True:
            client, _ = listener.accept()
            with client:
                data = b''
                while chunk := client.recv(65536):
                    data += chunk
                client.sendall(data)
    threading.Thread(target=loop, daemon=True).start()


def main(root, processes, hub, names, delay):
    sh('ip', 'netns', 'add', hub)
    for step in ('link add br0 type bridge', 'addr add 10.77.0.254/24 dev br0', 'link set br0 up', 'link set lo up'):
        sh(*inside(hub, 'ip', *step.split()))
    for i, name in enumerate(names):
        sh('ip', 'netns', 'add', name)
        sh(*inside(hub, 'ip', 'link', 'add', f'p{i}', 'type', 'veth', 'peer', 'name', 'eth0', 'netns', name))
        sh(*inside(hub, 'ip', 'link', 'set', f'p{i}', 'master', 'br0', 'up'))
        for step in ('link set lo up', f'addr add 10.77.0.{i + 1}/24 dev eth0', 'link set eth0 up', 'route add default via 10.77.0.254'):
            sh(*inside(name, 'ip', *step.split()))
    config = root / 'relay.toml'
    config.write_text('enable_relay = true\nhttp_bind_addr = "127.0.0.1:3341"\nenable_quic_addr_discovery = false\nenable_metrics = false\n')
    processes.append(sp.Popen(inside(hub, RELAY, '--config-path', config), stdout=sp.DEVNULL, stderr=sp.DEVNULL))
    processes.append(sp.Popen(inside(hub, sys.executable, '-c', RELAY_PROXY, delay)))
    homes = [root / name for name in names]
    ids = []
    for home in homes:
        home.mkdir(mode=0o700)
        ids.append(sh(BIN / 'mesh-roster', 'keygen', '--key', home / 'node.key', capture_output=True, text=True).stdout.strip())
    members = root / 'members.json'
    members.write_text(json.dumps([dict(name=f'n{i}', node_id=node) for i, node in enumerate(ids)]))
    invitation = sh(BIN / 'mesh-roster', 'publish', root / 'domain', 'handover', members, capture_output=True).stdout

    serve_echo(root / 'echo.sock')

    def start(i, port=4100):
        home = homes[i]
        config = home / 'meshd.toml'
        config.write_text(config.read_text().replace('0.0.0.0:4100', f'0.0.0.0:{port}'))
        (home / 'core.sock').unlink(missing_ok=True)
        process = sp.Popen(inside(names[i], BIN / 'meshd', '--config', home / 'meshd.toml'), stdout=sp.DEVNULL, stderr=sp.DEVNULL)
        processes.append(process)
        return process
    for i, home in enumerate(homes):
        sh(BIN / 'mesh-roster', 'join', home, input=invitation, stdout=sp.DEVNULL)
        values = dict(socket_path=home / 'core.sock', roster_file=home / 'roster.json', roster_cache=home / 'cache.json', key_path=home / 'node.key',
                      domain_pubkey=json.loads(invitation)['domain_pubkey'], bind_addr='0.0.0.0:4100')
        home.joinpath('meshd.toml').write_text(''.join(f'{key} = {json.dumps(str(value))}\n' for key, value in values.items()) +
                                               'use_n0_public_relays = false\nrelay_policy = [{ url = "http://10.77.0.254:3340" }]\n' +
                                               f'[services]\necho = "{root}/echo.sock"\n')
    first = [start(i) for i in range(3)][0]

    def seen(observer):
        try:
            view = status(homes[observer])
        except (OSError, ValueError, IndexError):
            return None
        return view['alive_table'][ids[0]] | {'epoch': view['epoch'], 'owner': view['owner_node_id']}

    def settle():
        deadline = time.monotonic() + 45
        while time.monotonic() < deadline:
            views = [seen(1), seen(2)]
            if all(view and view['confirmed'] and view['status'] == 'alive' and view['owner'] == ids[0] for view in views):
                return views[0]['epoch']
            time.sleep(.3)
        raise AssertionError('the members did not settle')

    def on_relay():
        return [seen(observer)['last_rtt_ms'] > 40 for observer in (1, 2)]

    def settle_on_direct_path():
        if not delay:
            return time.sleep(12)
        deadline = time.monotonic() + 90
        while any(on_relay()):
            assert time.monotonic() < deadline, 'the connection never returned to the direct path'
            time.sleep(.5)

    epoch = settle()

    def direct_paths(action):
        for direction in ('INPUT', 'OUTPUT'):
            sh(*inside(names[0], 'iptables', action, direction, '-p', 'udp', '-j', 'DROP'))

    misses = 0
    for _ in range(ROUNDS):
        settle_on_direct_path()
        direct_paths('-I')
        started = time.monotonic()
        while time.monotonic() - started < OBSERVE:
            for observer in (1, 2):
                view = seen(observer)
                misses = max(misses, view['misses'])
                assert view['status'] == 'alive' and view['epoch'] == epoch, f'lost path changed the coordinator: {view}'
            time.sleep(.2)
        assert view['misses'] == 0, view
        assert not delay or all(on_relay()), 'the connection is not on the relay'
        direct_paths('-D')
    print(f'direct path lost {ROUNDS} times: at most {misses} missed probe(s) in a row, same coordinator', flush=True)

    def answered():
        body = json.dumps(dict(peer=ids[0], service='echo', task_id=str(time.monotonic()), body='ping')).encode()
        try:
            return ask(homes[1], 'POST', '/v1/send', body, 2).get('body') == 'ping'
        except (OSError, ValueError, IndexError):
            return False

    settle_on_direct_path()
    assert answered(), 'the service does not answer before the restart'
    sp.run(['pkill', '-TERM', '-f', f'meshd --config {homes[0]}/'], check=False)
    first.wait()
    first, restarted = start(0, 4101), time.monotonic()
    while not answered():
        assert time.monotonic() - restarted < RESTARTED, 'the service did not come back after a planned restart'
        time.sleep(.05)
    back = time.monotonic() - restarted
    assert back < RESTARTED, f'the service took {back:.1f}s to come back after a planned restart'
    while time.monotonic() - restarted < OBSERVE:
        for observer in (1, 2):
            view = seen(observer)
            assert view['status'] == 'alive' and view['epoch'] == epoch, f'a planned restart changed the coordinator: {view}'
        time.sleep(.2)
    print(f'planned restart: service back after {back:.1f}s, same coordinator', flush=True)

    sp.run(['pkill', '-9', '-f', f'meshd --config {homes[0]}/'], check=False)
    first.wait()
    time.sleep(20)
    assert seen(2)['status'] == 'dead', 'a stopped node must be declared dead'
    start(0)
    started = time.monotonic()
    while (view := seen(2))['status'] != 'alive':
        assert time.monotonic() - started < 10, f'the restarted node was not heard: {view}'
        time.sleep(.2)
    print(f'restarted node heard after {time.monotonic() - started:.1f}s', flush=True)


if __name__ == '__main__':
    for number, delay in enumerate(RELAY_DELAYS):
        started, hub, spaces = [], f'{TAG}{number}h', [f'{TAG}{number}n{i}' for i in range(3)]
        print(f'relay delay {delay * 1000:.0f} ms', flush=True)
        with TemporaryDirectory(prefix='mesh-handover-') as tmp:
            try:
                main(Path(tmp), started, hub, spaces, delay)
            finally:
                for process in started:
                    process.kill()
                for process in started:
                    process.wait()
                for name in (hub, *spaces):
                    sp.run(['ip', 'netns', 'del', name], check=False, stderr=sp.DEVNULL)
