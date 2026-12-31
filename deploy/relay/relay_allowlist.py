#!/usr/bin/env python3
"""Keep the iroh relay's allowlist equal to the union of the node ids in the signed rosters.

Three commands, standard library only:

  push   --config FILE --state FILE
         On the host that publishes rosters: sends each roster whose bytes changed (or
         that was last sent a day ago) to the relay over SSH, one connection per roster.
  import --inbox DIR --sources FILE
         On the relay, as the forced command of the publisher's key: stores stdin as
         DIR/<SSH_ORIGINAL_COMMAND>.json when that is a known source and a whole envelope.
  sync   --config FILE --sources FILE --state FILE --mesh-roster BIN
         On the relay, from a timer: verifies every roster with `mesh-roster verify`,
         keeps the ids of the newest roster seen per source, writes their union into
         the relay config and restarts the relay only when the list changed.

A roster that is missing, broken or not newer than the one applied keeps the last good
ids of its source. An empty union is never written. An allowlist the relay refused is not
tried again until the ids or the config around the list change.

The sources file is [{"name", "pubkey", "path"}]: the domain public key as 64 hex
characters and the signed roster's path on this host. The push config is
{"relay": "user@host", "identity": "ssh key file", "sources": [{"name", "path"}]}.
"""
import argparse
import hashlib
import json
import os
import re
import subprocess
import sys
import tempfile
import time

LIMIT = 1 << 20       # a signed roster is a few KiB
DAY = 86400           # an unchanged roster is sent again after a day, so a lost copy heals
SETTLE = 2            # seconds a restarted relay gets before it counts as up
SERVICE = 'mesh-iroh-relay.service'
MANAGED = '# Managed by relay_allowlist.py from the signed rosters: do not edit by hand.'
NAME = re.compile(r'[a-z0-9][a-z0-9-]{0,31}\Z')
HEX64 = re.compile(r'[0-9a-f]{64}\Z')
TABLE = re.compile(r'\s*\[access\]\s*(#.*)?\Z')


# Decisions: pure functions over values that were read beforehand.

def order_key(roster):
    """Rosters of one source are ordered by serial (older: version), then by issue time."""
    hlc = roster.get('issued_at_hlc') or {}
    return (roster.get('serial') or roster.get('version') or 0,
            roster.get('issued_at') or hlc.get('physical_ms') or 0, hlc.get('logical') or 0)


def decide(prev, rosters):
    """(state, ids, problems): per source the ids of the newest roster seen so far.

    rosters maps a source name to its verified roster or None. A source without a roster,
    or with one that is not newer than the recorded one, keeps the ids it had.
    """
    state, problems = {}, []
    for name in sorted(rosters):
        roster, record = rosters[name], dict(prev.get(name) or {})
        if roster is None:
            problems.append('%s: no verified roster; its last good ids stay' % name)
        else:
            key = list(order_key(roster))
            if record.get('key') and key < record['key']:
                problems.append('%s: the roster is older than the one applied' % name)
            elif key != record.get('key'):
                record.update(key=key, ids=sorted({node['node_id'] for node in roster['nodes']}
                                                  - set(roster.get('revoked_nodes') or [])))
        state[name] = record
    ids = sorted(set().union(*(record.get('ids', ()) for record in state.values())))
    return state, ids, problems


def section(text):
    """[start, end) of the [access] table of a relay config, or None without that table."""
    lines = text.split('\n')
    start = next((i for i, line in enumerate(lines) if TABLE.match(line)), None)
    if start is None:
        return None
    end = next((i for i in range(start + 1, len(lines)) if lines[i].lstrip().startswith('[')), len(lines))
    return start, end


def allowlisted(text):
    """The ids in the [access] table of a relay config, or None without that table."""
    span = section(text)
    if span is None:
        return None
    return sorted(set(re.findall(r'[0-9a-f]{64}', '\n'.join(text.split('\n')[span[0]:span[1]]))))


def with_allowlist(text, ids):
    """The config with its [access] table replaced by the managed list.

    A config without the table gets it at the end. Everything else is kept as it was.
    """
    lines = text.split('\n')
    block = [MANAGED, '[access]', 'allowlist = ['] + ['  "%s",' % i for i in ids] + [']']
    span = section(text)
    if span is None:
        head = lines[:-1] if lines[-1] == '' else lines
        return '\n'.join(head) + '\n\n' + '\n'.join(block) + '\n'
    body = lines[span[0]:span[1]]
    while body and not body[-1].strip():
        body.pop()
    return '\n'.join(lines[:span[0]] + block + [''] * (span[1] - span[0] - len(body)) + lines[span[1]:])


def attempt_key(text, ids):
    """What an apply would write: the ids and the config around the list, without the list itself."""
    lines = text.split('\n')
    span = section(text)
    around = text if span is None else '\n'.join(lines[:span[0]] + lines[span[1]:])
    return hashlib.sha256(json.dumps([sorted(ids), around]).encode()).hexdigest()


def sources(data):
    """[{name, pubkey, path}] from the sources file; a broken file is refused."""
    names, listed = set(), []
    for item in json.loads(data):
        name, key, path = (item.get(k) or '' for k in ('name', 'pubkey', 'path'))
        if not (NAME.match(name) and HEX64.match(key) and os.path.isabs(path)) or name in names:
            raise ValueError('a source needs a unique name, a 64-hex domain public key and an absolute path')
        names.add(name)
        listed.append({'name': name, 'pubkey': key, 'path': path})
    return listed


def due(digest, record, now):
    """Send a roster whose bytes changed, and send it again after a day."""
    return not record or record['digest'] != digest or now - record['at'] >= DAY


def envelope(data):
    """True when the bytes are a whole signed roster: {"roster": {...}, "signature": "..."}."""
    try:
        value = json.loads(data)
    except ValueError:
        return False
    return (isinstance(value, dict) and isinstance(value.get('roster'), dict)
            and isinstance(value.get('signature'), str))


# Adapters: files, processes and the clock, each used in one place.

def read(path):
    with open(path, 'rb') as handle:
        return handle.read()


def atomic_write(path, data, mode=0o644):
    """A temporary file in the same directory, then rename: a reader sees the old or the new file."""
    handle, temporary = tempfile.mkstemp(dir=os.path.dirname(os.path.abspath(path)))
    try:
        os.fchmod(handle, mode)
        with os.fdopen(handle, 'wb') as file:
            file.write(data)
        os.replace(temporary, path)
    except BaseException:
        os.unlink(temporary)
        raise


def load_json(path, default):
    return json.loads(read(path)) if os.path.exists(path) else default


def save_json(path, value):
    data = json.dumps(value, indent=1, sort_keys=True).encode()
    if not os.path.exists(path) or read(path) != data:
        atomic_write(path, data)


def verified(tool, source):
    """The roster signed for the source's domain, or None with the reason on stderr."""
    result = subprocess.run([tool, 'verify', source['path'], '--pubkey', source['pubkey']],
                            capture_output=True, text=True, timeout=60)
    try:
        roster = json.loads(result.stdout)
    except ValueError:
        roster = None
    if result.returncode == 0 and isinstance(roster, dict) and isinstance(roster.get('nodes'), list) \
            and all(isinstance(node, dict) and HEX64.match(str(node.get('node_id') or ''))
                    for node in roster['nodes']):
        return roster
    reason = result.stderr.strip().splitlines()[-1] if result.stderr.strip() else 'roster without valid node ids'
    print('%s: %s' % (source['name'], reason), file=sys.stderr)
    return None


def apply(config, old, new):
    """Swap the config in and restart the relay; a relay that does not come back gets the old one."""
    mode = os.stat(config).st_mode & 0o777
    atomic_write(config, new, mode)
    try:
        subprocess.run(['systemctl', 'restart', SERVICE], check=True)
        time.sleep(SETTLE)
        up = subprocess.run(['systemctl', 'is-active', '--quiet', SERVICE]).returncode == 0
    except subprocess.CalledProcessError:
        up = False
    if not up:
        atomic_write(config, old, mode)
        subprocess.run(['systemctl', 'restart', SERVICE], check=True)
        raise SystemExit('the relay did not come back with the new allowlist: the previous config is back')


# Commands.

def sync(args):
    rosters = {source['name']: verified(args.mesh_roster, source)
               for source in sources(read(args.sources))}
    recorded = load_json(args.state, {})
    state, ids, problems = decide(recorded.get('sources', {}), rosters)
    old = read(args.config)
    current = allowlisted(old.decode())
    for problem in problems:
        print(problem, file=sys.stderr)
    if not ids:
        print('no verified roster: the allowlist stays as it is', file=sys.stderr)
        return 1
    key = attempt_key(old.decode(), ids)
    rejected = recorded.get('rejected') or {}
    if current != ids and rejected.get('key') == key:
        print('the relay refused this allowlist before (%s): it is not tried again until the ids or the config change'
              % rejected.get('error'), file=sys.stderr)
        return 1
    try:
        if current != ids:
            apply(args.config, old, with_allowlist(old.decode(), ids).encode())
    except (SystemExit, subprocess.SubprocessError) as error:
        save_json(args.state, {'sources': state, 'rejected': {'key': key, 'error': str(error)}})
        raise
    save_json(args.state, {'sources': state})
    if current != ids:
        print('allowlist now has %d node ids' % len(ids))
    return int(bool(problems))


def run_import(args):
    names = {source['name'] for source in sources(read(args.sources))}
    name = (os.environ.get('SSH_ORIGINAL_COMMAND') or '').strip()
    data = sys.stdin.buffer.read(LIMIT + 1)
    if name not in names:
        raise SystemExit('unknown roster source')
    if len(data) > LIMIT or not envelope(data):
        raise SystemExit('not a whole signed roster')
    atomic_write(os.path.join(args.inbox, name + '.json'), data, 0o644)


def push(args):
    config = json.loads(read(args.config))
    state, failed = load_json(args.state, {}), False
    for source in config['sources']:
        data = read(source['path'])
        digest, now = hashlib.sha256(data).hexdigest(), time.time()
        if not due(digest, state.get(source['name']), now):
            continue
        result = subprocess.run(['ssh', '-o', 'BatchMode=yes', '-o', 'IdentitiesOnly=yes', '-o', 'ConnectTimeout=10',
                                 '-i', config['identity'], config['relay'], source['name']],
                                input=data, capture_output=True, timeout=60)
        if result.returncode:
            failed = True
            print('%s: %s' % (source['name'], result.stderr.decode().strip() or 'ssh exited %d' % result.returncode),
                  file=sys.stderr)
            continue
        state[source['name']] = {'digest': digest, 'at': int(now)}
        save_json(args.state, state)
    return int(failed)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.split('\n\n')[0])
    commands = parser.add_subparsers(dest='command', required=True)
    for name, options in (('push', ('config', 'state')), ('import', ('inbox', 'sources')),
                          ('sync', ('config', 'sources', 'state', 'mesh-roster'))):
        command = commands.add_parser(name)
        for option in options:
            command.add_argument('--' + option, required=True)
    args = parser.parse_args(argv)
    try:
        return {'push': push, 'import': run_import, 'sync': sync}[args.command](args)
    except (OSError, ValueError, KeyError, subprocess.SubprocessError) as error:
        raise SystemExit('%s: %s' % (args.command, error))


if __name__ == '__main__':
    sys.exit(main())
