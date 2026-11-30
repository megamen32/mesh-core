"""Run four real mesh-node processes with private rosters and independent keys."""
import json
import os
from pathlib import Path
import shlex
import signal
import socket
import subprocess as sp
import sys
import tempfile
import time
from contextlib import ExitStack

node, roster = map(os.path.abspath, sys.argv[1:3])
live = sys.argv[3:] == ["--live"]
hosts = {"parent-b": "100.100.101.11", "child-a": "100.82.225.10"} if live else {}
names = ["parent-a", "parent-b", "child-a", "child-b"]
interval = 2000 if live else 250


def wait_for(label, check):
    end = time.monotonic() + (75 if live else 15)
    while time.monotonic() < end:
        result = check()
        if result:
            print(label, result, flush=True)
            return result
        time.sleep(.25)
    raise AssertionError("timed out: " + label)


def remote(host, command):
    return sp.check_output(["ssh", "-oBatchMode=yes", "-oConnectTimeout=5",
                            "root@" + host, command], timeout=20, text=True)


with ExitStack() as stack:
    base = Path(stack.enter_context(tempfile.TemporaryDirectory(prefix="mesh-t10-")))
    proc = {}
    ids = {}
    ports = {}
    config = {}
    for name in names:
        directory = base / name
        directory.mkdir()
        ids[name] = sp.check_output([roster, "keygen", "--key", directory / "node.key"], text=True).strip()
        if not live:
            sock = stack.enter_context(socket.socket(type=socket.SOCK_DGRAM))
            sock.bind(("127.0.0.1", 0))
            ports[name] = sock
    layout = json.loads(sp.check_output([roster, "template", "nested"]))
    for domain, draft in layout.items():
        key = base / (domain + ".key")
        pub = sp.check_output([roster, "keygen", "--key", key], text=True).strip()
        for entry in draft["nodes"]:
            name = entry["name"]
            entry["node_id"] = ids[name]
            if not live:
                entry["addrs_hint"] = ["127.0.0.1:" + str(ports[name].getsockname()[1])]
        if live:
            draft["relays"] = [dict(url=f"https://{h}.bezrabotnyi.com:7443", node_id=h)
                               for h in ["vusa", "vpn2", "fi"]]
        draft_file = base / (domain + ".json")
        draft_file.write_text(json.dumps(draft))
        signed = sp.check_output([roster, "sign", draft_file, "--key", key])
        for name in names:
            if not name.startswith(domain):
                continue
            directory = base / name
            (directory / "signed").write_bytes(signed)
            config[name] = dict(use_n0_public_relays=False, relay_only=live,
                                key_path=str(directory / "node.key"), domain_pubkey=pub,
                                roster_file=str(directory / "signed"), roster_cache=str(directory / "cache"),
                                leader=dict(interval_ms=interval, missed_pings=3, return_delay_ms=1000),
                                load_interval_secs=1)
            if not live:
                config[name]["bind_addr"] = f"127.0.0.1:{ports[name].getsockname()[1]}"
            (directory / "config").write_text(json.dumps(config[name]))
    for sock in ports.values():
        sock.close()
    for name, host in hosts.items():
        remote(host, f"umask 077 && mkdir {base}")
        stack.callback(remote, host, f"rm -rf -- {base} && test ! -e {base}")
        sp.run(["scp", "-q", "-r", node, str(base / name), f"root@{host}:{base}/"], check=True, timeout=120)

    def stop(name):
        if name not in proc:
            return
        if name in hosts:
            directory = base / name
            remote(hosts[name], f'pid=$(cat {directory}/pid); if test "$(readlink /proc/$pid/exe)" = {base}/mesh-node; then kill -INT "$pid"; fi')
        else:
            proc[name].send_signal(signal.SIGINT)
        proc.pop(name).wait(timeout=15)

    def start(name):
        directory = base / name
        args = ["--config", str(directory / "config"), "--load-table-json", "1"]
        if name in hosts:
            command = f"echo $$ > {directory}/pid; exec {base}/mesh-node {shlex.join(args)}"
            argv = ["ssh", "-oBatchMode=yes", "root@" + hosts[name], command]
        else:
            argv = [node, *args]
        log = stack.enter_context((directory / "log").open("a"))
        proc[name] = sp.Popen(argv, stdout=log, stderr=log)
        stack.callback(stop, name)

    def status(name):
        directory = base / name
        path = directory / "owner-status.json"
        if name in hosts:
            raw = remote(hosts[name], f"test ! -e {path} || cat {path}")
            return json.loads(raw) if raw else {}
        return json.loads(path.read_bytes()) if path.exists() else {}

    def child_sample():
        lines = (base / "child-b/log").read_text().splitlines()
        for line in reversed(lines):
            if line.startswith('{"load_table"'):
                for row in json.loads(line)["load_table"]:
                    load = row["load"]
                    if load["node_id"] == ids["child-a"] and not row["stale"]:
                        if live:
                            assert load["reachable_via"] == "relay"
                        return load["hlc"]["physical_ms"]
                return 0
        return 0

    for name in names:
        start(name)
    def parent_sees(name):
        return status("parent-a").get("child_owners", {}).get("home") == ids[name]

    wait_for("parent resolves child -> child-a", lambda: parent_sees("child-a"))
    def parent_link(up):
        row = status("parent-a").get("alive_table", {}).get(ids["parent-b"], {})
        return row.get("status") == ("alive" if up else "dead") and (not up or row["misses"] == 0)
    wait_for("parent-b reachable", lambda: parent_link(True))
    wait_for("child owner fi/child-a", lambda: status("child-b").get("owner_node_id") == ids["child-a"])
    before = wait_for("child gossip HLC before stop", child_sample)
    stop("parent-b")
    wait_for("parent-b marked dead", lambda: parent_link(False))
    if not live:
        stop("parent-a")
    cut = child_sample() or before
    wait_for("fresh child gossip HLC during outage", lambda: now if (now := child_sample()) > max(cut, before) else 0)
    assert status("child-b")["owner_node_id"] == ids["child-a"]
    assert status("child-a")["owner_node_id"] == ids["child-a"]
    if not live:
        start("parent-a")
    start("parent-b")
    wait_for("parent-b restored", lambda: parent_link(True))
    wait_for("restored parent resolves child", lambda: status("parent-b").get("child_owners", {}).get("home") == ids["child-a"])
    if not live:
        stop("child-a")
        wait_for("parent follows new child owner", lambda: parent_sees("child-b"))
