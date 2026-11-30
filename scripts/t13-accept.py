#!/usr/bin/env python3
"""Run on server-100. B briefly stops the three fleet relay services."""
import argparse
from contextlib import ExitStack
import getpass
import os
import json
from pathlib import Path
import re
import runpy
import select
import shlex
import subprocess as sp
import sys
import tempfile
import time

ROOT = Path(__file__).resolve().parents[1]
t3 = runpy.run_path(str(ROOT / "scripts/t3-lan-down.py"))
HOSTS = dict(home=None, vusa="root@100.100.101.11", fi="root@100.82.225.10",
             vpn2="root@100.87.62.22")
URLS = t3["URLS"]
UNIT = t3["UNIT"]


def command(host, *args, timeout=45):
    args = list(map(str, args))
    if host:
        args = ["ssh", "-n", "-oBatchMode=yes", "-oConnectTimeout=6", host, shlex.join(args)]
    return sp.check_output(args, text=True, timeout=timeout).strip()


def setup(stack, base, bins):
    roster = bins / "mesh-roster"
    pub = command(None, roster, "keygen", "--key", base / "domain.key")
    ids = {}
    draft = dict(domain_id=base.name, version=1, issued_at_hlc=dict(physical_ms=1, logical=0),
                 nodes=[], relays=[])
    for i, name in enumerate(HOSTS):
        path = base / name
        path.mkdir()
        ids[name] = command(None, roster, "keygen", "--key", path / "node.key")
        draft["nodes"].append(dict(name=name, priority=i, roles=["candidate"], node_id=ids[name]))
    for name, url in zip(t3["NAMES"], URLS):
        draft["relays"].append(dict(url=url, node_id=ids[name]))
    (base / "draft").write_text(json.dumps(draft))
    signed = command(None, roster, "sign", base / "draft", "--key", base / "domain.key")
    for name, host in HOSTS.items():
        path = base / name
        (path / "signed").write_text(signed)
        (path / "config").write_text(json.dumps(dict(domain_pubkey=pub, roster_file=str(path/"signed"),
            roster_cache=str(path/"cache"), key_path=str(path/"node.key"), relay_only=True,
            use_n0_public_relays=True)))
        if host:
            command(host, "mkdir", "-m700", base)
            stack.callback(command, host, "rm", "-rf", "--", base)
            sp.run(["scp", "-qoBatchMode=yes", "-r", str(path), str(bins/"mesh-node"),
                    str(bins/"mesh-ping"), f"{host}:{base}/"], check=True, timeout=150)
    return ids


def owner(base, bins, ids):
    unit = base.name + ".service"
    sudo = ["sudo", "-n"]
    ctl = ["systemctl", "set-property", "--runtime", unit]

    # Stream from the observer. Opening a new SSH connection for each read adds
    # a handshake to an eight-second measurement and can miss the boundary.
    watch = """
from pathlib import Path
import select, sys, time
path = Path(sys.argv[1])
last = None
end = time.monotonic() + 180
while time.monotonic() < end:
    if path.exists():
        stamp = path.stat().st_mtime_ns
        if stamp != last:
            print(path.read_text().strip().replace(chr(10), ' '), flush=True)
            last = stamp
    if select.select([sys.stdin], [], [], .025)[0]:
        break
"""

    def wait(label, predicate, limit=60):
        end = time.monotonic() + limit
        while time.monotonic() < end:
            if not select.select([stream.stdout], [], [], max(0, end - time.monotonic()))[0]:
                break
            line = stream.stdout.readline()
            if not line:
                raise RuntimeError("fi observer closed")
            view = json.loads(line)
            if predicate(view):
                return view
        raise TimeoutError(label)

    with ExitStack() as processes:
        for name, host in HOSTS.items():
            prefix = [] if host else sudo
            exe = (base if host else bins) / "mesh-node"
            command(host, *prefix, "systemd-run", "--quiet", "--collect", "--unit", unit,
                    "-p", "RuntimeMaxSec=240", "-p", "User=" + ("root" if host else getpass.getuser()),
                    exe, "--config", base/name/"config")
            processes.callback(command, host, *prefix, "systemctl", "stop", unit)
        stream = sp.Popen(["ssh", "-ToBatchMode=yes", HOSTS["fi"], shlex.join(
            ["python3", "-c", watch, str(base/"fi/owner-status.json")])],
            stdin=sp.PIPE, stdout=sp.PIPE, text=True)
        processes.callback(stream.wait, 10)
        processes.callback(stream.stdin.close)
        wait("baseline", lambda v: v["owner_node_id"] == ids["home"] and
             all(row["status"] == "alive" and row["misses"] == 0 for row in v["alive_table"].values()))
        timer = base.name + "-heal"
        command(None, *sudo, "systemd-run", "--quiet", "--collect", "--unit", timer, "--on-active=45s",
                *ctl, "IPAddressDeny=")
        processes.callback(command, None, *sudo, "systemctl", "stop", timer + ".timer")
        start = time.monotonic()
        command(None, *sudo, *ctl, "IPAddressDeny=any")
        try:
            view = wait("failover", lambda v: v["owner_node_id"] == ids["vusa"] and
                        v["alive_table"][ids["home"]]["status"] == "dead", 25)
            loss = time.monotonic() - start
            print(f"A fi saw vusa own role after {loss:.3f}s, misses={view['alive_table'][ids['home']]['misses']}", flush=True)
        finally:
            start = time.monotonic()
            command(None, *sudo, *ctl, "IPAddressDeny=")
        view = wait("return", lambda v: v["owner_node_id"] == ids["home"])
        delay = time.monotonic() - start
        hold = view["since_ms"] - view["alive_table"][ids["home"]]["recovered_at_ms"]
        print(f"A return {delay:.3f}s, hold {hold}ms", flush=True)
        return loss <= 8 and 10000 <= hold < 12500


class RelaySession(t3["Location"]):
    def __init__(self, base, name, node_id):
        self.id = node_id
        args = [str(base/"mesh-ping"), "--config", str(base/name/"config"), "session"]
        self.proc = sp.Popen(["ssh", "-ToBatchMode=yes", HOSTS[name], "exec " + shlex.join(args)],
                             stdin=sp.PIPE, stdout=sp.PIPE, text=True, bufsize=1)


def relays(base, ids):
    # The T3 session helper keeps one real endpoint per SSH stream until EOF.
    with ExitStack() as sessions:
        nodes = []
        for name in ("fi", "vusa"):
            node = RelaySession(base, name, ids[name])
            sessions.callback(node.close)
            if node.line(20) != "node_id=" + node.id:
                raise ValueError("session identity mismatch")
            nodes.append(node)
        ok = True
        allowed = set(URLS)
        with ExitStack() as recovery:
            for name in (None, "vpn2", "vusa", "fi"):
                if name:
                    t3["stop"](recovery, HOSTS[name], base.name)
                    if command_state(HOSTS[name]) != "inactive":
                        raise RuntimeError("stop unconfirmed: " + name)
                    allowed.remove(f"https://{name}.bezrabotnyi.com:7443/")
                for src, dst in (nodes, nodes[::-1]):
                    for attempt in range(2):
                        line = src.ping(dst)
                        url = line.split(" path=relay ")[-1]
                        valid = url in allowed if allowed else bool(
                            re.fullmatch(r"https://(?:use1|usw1|euc1|aps1)-1\.relay\.n0\.iroh\.link\.?/", url))
                        print("B", 3-len(allowed), "down", "fi->vusa" if src is nodes[0] else "vusa->fi",
                              line, "PASS" if valid else "FAIL", flush=True)
                        if valid:
                            break
                        if attempt == 0:
                            time.sleep(10)
                    ok &= valid
        return ok


def command_state(host):
    return command(host, "systemctl", "show", "-p", "ActiveState", "--value", UNIT)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--bin-dir", required=True, type=Path)
    p.add_argument("scenarios", nargs="+", choices=list("ABCD"))
    args = p.parse_args()
    bins = args.bin_dir.resolve()
    ok = True
    with ExitStack() as stack:
        base = Path(stack.enter_context(tempfile.TemporaryDirectory(prefix="mesh-t13-")))
        live = set(args.scenarios) & {"A", "B"}
        ids = setup(stack, base, bins) if live else {}
        for scenario in args.scenarios:
            try:
                if scenario == "A":
                    passed = owner(base, bins, ids)
                elif scenario == "B":
                    passed = relays(base, ids)
                elif scenario == "C":
                    passed = sp.run(["node", ROOT/"tests/service-client.mjs", bins/"mesh-core-service", "--t13"],
                                    env=dict(os.environ, TMPDIR=str(base)),
                                    timeout=30).returncode == 0
                else:
                    passed = sp.run(["cargo", "test", "--locked", "--features", "transport-iroh",
                                     "--test", "modes", "--", "--test-threads=1"], cwd=ROOT,
                                    env=dict(os.environ, CARGO_BUILD_JOBS="2"), timeout=600).returncode == 0
            except Exception as exc:
                print(scenario, str(exc), flush=True)
                passed = False
            print(scenario, "PASS" if passed else "FAIL", flush=True)
            ok &= passed
        if live:
            for name, host in HOSTS.items():
                if host:
                    state = command_state(host)
                    print(name, state, flush=True)
                    ok &= state == "active"
    return 0 if ok else 1


if __name__ == "__main__":
    import signal
    def interrupted(*_):
        raise KeyboardInterrupt
    signal.signal(signal.SIGTERM, interrupted)
    signal.signal(signal.SIGHUP, interrupted)
    sys.exit(main())
