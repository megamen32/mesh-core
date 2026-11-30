#!/usr/bin/env python3
"""Run four relay-only mesh scenarios. See docs/LAN_DOWN_TEST.md."""
import argparse
import contextlib
import concurrent.futures
import ipaddress
import itertools
import json
import os
from pathlib import Path
import re
import secrets
import selectors
import shlex
import signal
import socket
import subprocess as sp
import tempfile
import time

NAMES = ("vusa", "vpn2", "fi")
DOMAINS = [f"{n}.bezrabotnyi.com" for n in NAMES]
URLS = [f"https://{d}:7443/" for d in DOMAINS]
UNIT = "mesh-iroh-relay.service"
DENY = ("192.168.0.0/16", "10.0.0.0/8", "172.16.0.0/12", "100.64.0.0/10")


def run(args, **kwargs):
    return sp.run(args, text=True, capture_output=True, timeout=kwargs.pop("timeout", 40),
                  **kwargs)


def checked(args, **kwargs):
    result = run(args, **kwargs)
    if result.returncode:
        raise RuntimeError(f"{shlex.join(args)}: {result.stderr.strip() or result.stdout.strip()}")
    return result.stdout.strip()


def remote(host, *args):
    return checked(["ssh", "-n", "-oBatchMode=yes", "-oConnectTimeout=8", host, shlex.join(args)])


def namespace(stack, name):
    sudo = ["sudo", "-n"]
    ip = sudo + ["ip"]
    ns = ip + ["netns", "exec", name]
    if Path("/proc/sys/net/ipv4/ip_forward").read_text().strip() != "1":
        raise RuntimeError("Host IPv4 forwarding is disabled")
    uplink = json.loads(checked(["ip", "-j", "-4", "route", "get", "1.1.1.1"]))[0]["dev"]
    # A unique /30 from the benchmark range. Avoid overlapping existing host routes.
    routes = [ipaddress.ip_network(r["dst"], strict=False) for r in
              json.loads(checked(["ip", "-j", "-4", "route", "show", "table", "all"]))
              if r.get("dst", "default") != "default"]
    while True:
        subnet = ipaddress.ip_network(f"198.18.{secrets.randbelow(256)}.{4*secrets.randbelow(64)}/30")
        if not any(subnet.overlaps(r) for r in routes):
            break
    gateway, addr = map(str, subnet.hosts())
    def add(cmd, undo):
        checked(cmd)
        stack.callback(checked, undo)
    add(ip + ["netns", "add", name], ip + ["netns", "del", name])
    hostif = name + "h"
    add(ip + ["link", "add", hostif, "type", "veth", "peer", "name", "wan0", "netns", name],
        ip + ["link", "del", hostif])
    conf = "/etc/netns/" + name
    checked(sudo + ["mkdir", "-p", "/etc/netns"])
    add(sudo + ["mkdir", conf], sudo + ["rmdir", conf])
    hosts = "127.0.0.1 localhost\n"
    for domain in DOMAINS:
        public = socket.gethostbyname(domain)
        if not ipaddress.ip_address(public).is_global:
            raise RuntimeError(f"Expected public DNS for {domain}, got {public}")
        hosts += f"{public} {domain}\n"
    for file, data in [("hosts", hosts), ("resolv.conf", "nameserver 1.1.1.1\nnameserver 8.8.8.8\n")]:
        path = f"{conf}/{file}"
        checked(sudo + ["tee", path], input=data)
        stack.callback(checked, sudo + ["rm", path])
    checked(ns + ["sysctl", "-qw", "net.ipv6.conf.all.disable_ipv6=1"])
    for net in DENY:
        checked(ns + ["iptables", "-A", "OUTPUT", "-d", net, "-j", "DROP"])
    # Host rules apply only to this veth. Never change a global policy or sysctl.
    for table, chain, rule in [
        ("filter", "INPUT", ["-i", hostif, "-j", "DROP"]),
        ("filter", "FORWARD", ["-i", hostif, "-o", uplink, "-s", addr, "-j", "ACCEPT"]),
        ("filter", "FORWARD", ["-i", uplink, "-o", hostif, "-d", addr, "-m", "conntrack",
                               "--ctstate", "ESTABLISHED,RELATED", "-j", "ACCEPT"]),
        ("nat", "POSTROUTING", ["-o", uplink, "-s", addr, "-j", "MASQUERADE"]),
    ]:
        cmd = sudo + ["iptables", "-w", "5", "-t", table]
        add(cmd + ["-I", chain, "1"] + rule, cmd + ["-D", chain] + rule)
    checked(ip + ["addr", "add", gateway + "/30", "dev", hostif])
    checked(ip + ["link", "set", hostif, "up"])
    for args in [["link", "set", "lo", "up"], ["addr", "add", addr + "/30", "dev", "wan0"],
                 ["link", "set", "wan0", "up"], ["route", "add", "default", "via", gateway]]:
        checked(ip + ["-n", name] + args)
    return ns + ["setpriv", f"--reuid={os.getuid()}", f"--regid={os.getgid()}", "--clear-groups"]


class Location:
    def __init__(self, stack, binary, host, ns, work):
        self.host, self.ns = host, ns
        if host:
            directory = remote(host, "mktemp", "-d", "/tmp/mesh-t3.XXXXXXXX")
            if not re.fullmatch(r"/tmp/mesh-t3\.[A-Za-z0-9]{8}", directory):
                raise RuntimeError("Unexpected temporary directory")
            stack.callback(remote, host, "rmdir", directory)
            self.dir = Path(directory)
            stack.callback(remote, host, "rm", "-f", *[directory + "/" + f for f in
                                                       ("mesh-ping", "node.key", "config.json")])
            checked(["scp", "-q", str(binary), host + ":" + directory + "/mesh-ping"], timeout=120)
            self.binary = str(self.dir / "mesh-ping")
        else:
            self.dir, self.binary = work, str(binary)

    def start(self, stack, public):
        cfg = dict(relays=URLS, use_n0_public_relays=public, relay_only=True,
                   key_path=str(self.dir / "node.key"))
        path = str(self.dir / "config.json")
        cmd = [self.binary, "--config", path, "session"]
        if self.host:
            remote(self.host, "sh", "-c", 'printf "%s" "$1" > "$2"', "sh", json.dumps(cfg), path)
            cmd = ["ssh", "-T", "-oBatchMode=yes", self.host, "exec " + shlex.join(cmd)]
        else:
            Path(path).write_text(json.dumps(cfg))
            cmd = self.ns + cmd
        self.proc = sp.Popen(cmd, stdin=sp.PIPE, stdout=sp.PIPE, text=True, bufsize=1)
        stack.callback(self.close)
        line = self.line(20)
        if not re.fullmatch("node_id=[0-9a-f]{64}", line):
            raise RuntimeError(f"mesh-ping session startup: {line}")
        self.id = line[8:]

    def close(self):
        self.proc.stdin.close()  # EOF closes the remote endpoint too.
        try:
            self.proc.wait(timeout=10)
        except sp.TimeoutExpired:
            self.proc.kill()
            self.proc.wait()
        self.proc.stdout.close()

    def line(self, seconds):
        with selectors.DefaultSelector() as poll:
            poll.register(self.proc.stdout, selectors.EVENT_READ)
            if not poll.select(seconds):
                raise RuntimeError("mesh-ping session response timed out")
        line = self.proc.stdout.readline().strip()
        if not line:
            raise RuntimeError("mesh-ping session closed")
        return line

    def ping(self, node):
        self.proc.stdin.write(node.id + "\n")
        self.proc.stdin.flush()
        return self.line(70)


def restore(host, timer):
    remote(host, "systemctl", "start", UNIT)
    remote(host, "systemctl", "is-active", UNIT)
    remote(host, "systemctl", "stop", timer + ".timer")


def stop(stack, host, name):
    timer = name + "-restore"
    remote(host, "systemctl", "is-active", UNIT)
    remote(host, "systemd-run", "--quiet", "--unit", timer, "--on-active=12m",
           "systemctl", "start", UNIT)
    stack.callback(restore, host, timer)
    remote(host, "systemctl", "stop", UNIT)


def matrix(number, nodes, down, public=False):
    allowed = {url for n, url in zip(NAMES, URLS) if n not in down}
    pairs = list(itertools.permutations(nodes, 2))
    pending = set(pairs)
    results = {}
    # One outstanding command per endpoint. Retry failed directions after iroh
    # has had time to move the listening peer to a surviving home relay.
    for attempt in range(2):
        for shift in (1, 2):
            with concurrent.futures.ThreadPoolExecutor(max_workers=3) as pool:
                jobs = {}
                for i, src in enumerate(nodes):
                    dst = list(nodes)[(i + shift) % 3]
                    if (src, dst) in pending:
                        jobs[src, dst] = pool.submit(nodes[src].ping, nodes[dst])
                for pair, job in jobs.items():
                    line = job.result()
                    results[pair] = line
                    match = re.fullmatch(r"seq=1 rtt=[0-9.]+ms path=relay (https://\S+)", line)
                    if match and (public or match[1] in allowed):
                        pending.remove(pair)
        if not pending:
            break
        if attempt == 0:
            time.sleep(5)
    for src, dst in pairs:
        print(f"S{number} {src}->{dst} {results[src,dst]}", flush=True)
    print(f"S{number} {'FAIL' if pending else 'PASS'} {6-len(pending)}/6", flush=True)
    return not pending


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--binary", required=True, type=Path)
    p.add_argument("--vusa-ssh", required=True)
    p.add_argument("--fi-ssh", required=True)
    args = p.parse_args()
    tag = "mt3" + secrets.token_hex(4)
    binary = args.binary.resolve(strict=True)
    ok = True
    with tempfile.TemporaryDirectory(prefix="mesh-t3-") as work, contextlib.ExitStack() as stack:
        ns = namespace(stack, tag)
        nodes = {k: Location(stack, binary, host, ns, Path(work)) for k, host in
                 [('A', None), ('B', args.vusa_ssh), ('C', args.fi_ssh)]}
        for domain in DOMAINS:
            probe = run(ns + ["curl", "--noproxy", "*", "-fsS", "--max-time", "8", "-o", "/dev/null",
                              "https://" + domain + ":7443/"])
            print(f"A HTTPS {domain}: {probe.stderr.strip() if probe.returncode else 'OK'}", flush=True)
        with contextlib.ExitStack() as sessions, contextlib.ExitStack() as recovery:
            for node in nodes.values():
                node.start(sessions, False)
            ids = [n.id for n in nodes.values()]
            if len(set(ids)) != 3:
                raise RuntimeError("Expected three distinct identities")
            ok &= matrix(1, nodes, [])
            stop(recovery, args.vusa_ssh, tag)
            ok &= matrix(2, nodes, ["vusa"])
            stop(recovery, args.fi_ssh, tag)
            ok &= matrix(3, nodes, ["vusa", "fi"])
        with contextlib.ExitStack() as sessions:
            for node in nodes.values():
                node.start(sessions, True)
            if ids != [n.id for n in nodes.values()]:
                raise RuntimeError("Identity changed on restart")
            ok &= matrix(4, nodes, [], public=True)
    print("Cleanup complete", flush=True)
    return 0 if ok else 1


if __name__ == "__main__":
    def interrupt(*_):
        raise KeyboardInterrupt
    signal.signal(signal.SIGTERM, interrupt)
    signal.signal(signal.SIGHUP, interrupt)
    raise SystemExit(main())
