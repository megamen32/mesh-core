"""The relay allowlist follows the signed rosters: black-box runs of deploy/relay/relay_allowlist.py
with a stand-in mesh-roster, systemctl and ssh, plus tables for the pure decisions."""
import importlib.util
import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / 'deploy/relay/relay_allowlist.py'

# A roster is "signed" for its domain when signature is "<domain> signed" and the
# key is sha256(domain_id): the stand-in knows nothing about real keys.
MESH_ROSTER = '''#!%s
import hashlib, json, sys
try:
    envelope = json.load(open(sys.argv[2]))
    roster = envelope["roster"]
    signed = envelope["signature"] == roster["domain_id"] + " signed"
    pinned = sys.argv[4] == hashlib.sha256(roster["domain_id"].encode()).hexdigest()
except Exception:
    signed = pinned = False
if not (signed and pinned):
    sys.exit("roster signature verification failed")
json.dump(roster, sys.stdout)
''' % sys.executable

SYSTEMCTL = '''#!/bin/bash
[ "$1" = is-active ] && [ -e "$SYSTEMCTL_DEAD" ] && exit 3
[ "$1" = restart ] && [ -e "$SYSTEMCTL_FAIL" ] && exit 1
[ "$1" = restart ] && echo "$1 $2" >> "$SYSTEMCTL_LOG"
exit 0
'''

SSH = '''#!/bin/bash
echo "${@: -1}" >> "$SSH_LOG"
cat >> "$SSH_LOG.in"
exit "${SSH_EXIT:-0}"
'''

A, B, C = 'a' * 64, 'b' * 64, 'c' * 64


def module():
    spec = importlib.util.spec_from_file_location('relay_allowlist', SCRIPT)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def pin(domain):
    import hashlib
    return hashlib.sha256(domain.encode()).hexdigest()


class Decisions(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.mod = module()

    def test_order_key_follows_both_roster_shapes(self):
        key = self.mod.order_key
        self.assertGreater(key({'serial': 3, 'issued_at': 5}), key({'serial': 2, 'issued_at': 9}))
        self.assertGreater(key({'version': 4, 'issued_at_hlc': {'physical_ms': 1, 'logical': 0}}),
                           key({'version': 3, 'issued_at_hlc': {'physical_ms': 9, 'logical': 9}}))

    def test_decide_keeps_the_last_good_ids_of_a_failed_or_older_source(self):
        rosters = {'hands': {'serial': 2, 'nodes': [{'node_id': A}, {'node_id': B}]},
                   'fleet': {'version': 1, 'nodes': [{'node_id': C}]}}
        state, ids, problems = self.mod.decide({}, rosters)
        self.assertEqual((ids, problems), ([A, B, C], []))
        older = {'hands': {'serial': 1, 'nodes': [{'node_id': B}]},
                 'fleet': {'version': 2, 'nodes': [{'node_id': C}], 'revoked_nodes': [C]}}
        state, ids, problems = self.mod.decide(state, older)
        self.assertEqual((ids, problems), ([A, B], ['hands: the roster is older than the one applied']))
        same = {'hands': {'serial': 2, 'nodes': [{'node_id': A}]}, 'fleet': None}
        state, ids, problems = self.mod.decide(state, same)
        self.assertEqual((ids, problems), ([A, B], ['fleet: no verified roster; its last good ids stay']))

    def test_with_allowlist_replaces_the_table_and_keeps_the_rest(self):
        text = ('enable_relay = true\n\n# owner nodes only\n[access]\nallowlist = [\n  "%s",\n]\n\n'
                '[tls]\nhttps_bind_addr = "0.0.0.0:8443"\n') % A
        out = self.mod.with_allowlist(text, [B, C])
        self.assertTrue(out.startswith('enable_relay = true\n\n# owner nodes only\n' + self.mod.MANAGED + '\n[access]\nallowlist = [\n  "%s",\n  "%s",\n]\n' % (B, C)))
        self.assertTrue(out.endswith(']\n\n[tls]\nhttps_bind_addr = "0.0.0.0:8443"\n'))
        self.assertEqual(self.mod.allowlisted(out), [B, C])
        bare = 'enable_relay = true\n'
        out = self.mod.with_allowlist(bare, [A])
        self.assertEqual(out, bare + '\n' + self.mod.MANAGED + '\n[access]\nallowlist = [\n  "%s",\n]\n' % A)
        self.assertEqual(self.mod.allowlisted(bare), None)

    def test_attempt_key_follows_the_ids_and_the_config_around_the_list(self):
        key = self.mod.attempt_key
        text = ('enable_relay = true\n\n[access]\nallowlist = [\n  "%s",\n]\n\n'
                '[tls]\nhttps_bind_addr = "0.0.0.0:8443"\n') % A
        same = key(text, [B])
        self.assertEqual(key(text.replace(A, B), [B]), same)
        self.assertNotEqual(key(text, [B, C]), same)
        self.assertNotEqual(key(text.replace('8443', '9443'), [B]), same)

    def test_template_ships_closed(self):
        self.assertEqual(self.mod.allowlisted((ROOT / 'deploy/relay/iroh-relay.toml').read_text()), [])


class Runs(unittest.TestCase):
    def setUp(self):
        self.root = Path(tempfile.mkdtemp())
        self.bin = self.root / 'bin'
        self.bin.mkdir()
        for name, body in (('mesh-roster', MESH_ROSTER), ('systemctl', SYSTEMCTL), ('ssh', SSH)):
            path = self.bin / name
            path.write_text(body)
            path.chmod(0o755)
        self.env = dict(os.environ, PATH='%s%s%s' % (self.bin, os.pathsep, os.environ['PATH']),
                        SYSTEMCTL_LOG=str(self.root / 'systemctl.log'),
                        SYSTEMCTL_DEAD=str(self.root / 'relay-dead'),
                        SYSTEMCTL_FAIL=str(self.root / 'restart-fails'),
                        SSH_LOG=str(self.root / 'ssh.log'))
        self.inbox = self.root / 'inbox'
        self.inbox.mkdir()
        self.sources = self.root / 'sources.json'
        self.state = self.root / 'state.json'
        self.config = self.root / 'iroh-relay.toml'
        self.config.write_bytes((ROOT / 'deploy/relay/iroh-relay.toml').read_bytes())

    def tearDown(self):
        for path in sorted(self.root.rglob('*'), reverse=True):
            path.unlink() if path.is_file() else path.rmdir()
        self.root.rmdir()

    def tool(self, *args, **kwargs):
        kwargs.setdefault('env', self.env)
        return subprocess.run([sys.executable, str(SCRIPT)] + [str(a) for a in args],
                              capture_output=True, text=True, timeout=60, **kwargs)

    def roster(self, name, domain, nodes, serial=1, revoked=()):
        """Write a source's signed roster and return its sources entry."""
        envelope = {'roster': {'domain_id': domain, 'serial': serial, 'issued_at': 100 + serial,
                               'nodes': [{'node_id': n, 'name': n[:4]} for n in nodes],
                               'revoked_nodes': list(revoked)},
                    'signature': domain + ' signed'}
        path = self.inbox / (name + '.json')
        path.write_text(json.dumps(envelope))
        return {'name': name, 'pubkey': pin(domain), 'path': str(path)}

    def list_sources(self, *entries):
        self.sources.write_text(json.dumps(entries))

    def sync(self):
        return self.tool('sync', '--config', self.config, '--sources', self.sources,
                        '--state', self.state, '--mesh-roster', 'mesh-roster')

    def log(self, name):
        path = self.root / name
        return path.read_text().splitlines() if path.exists() else []

    def test_new_rosters_fill_the_allowlist_and_restart_the_relay_once(self):
        self.list_sources(self.roster('hands', 'hands', [A, B], serial=2), self.roster('fleet', 'fleet', [C]))
        self.assertEqual(self.sync().returncode, 0)
        self.assertEqual(self.log('systemctl.log'), ['restart mesh-iroh-relay.service'])
        self.assertEqual(json.loads(self.state.read_text())['sources']['hands']['key'], [2, 102, 0])
        before = self.config.read_bytes()
        self.assertEqual(self.sync().returncode, 0)
        self.assertEqual((self.config.read_bytes(), self.log('systemctl.log')), (before, ['restart mesh-iroh-relay.service']))

    def test_a_missing_broken_or_older_roster_keeps_the_last_good_ids(self):
        self.list_sources(self.roster('hands', 'hands', [A, B], serial=2), self.roster('fleet', 'fleet', [C]))
        self.sync()
        before = self.config.read_bytes()
        hands = self.roster('hands', 'hands', [B], serial=1)
        self.list_sources(hands, self.roster('fleet', 'fleet', [C], serial=0))
        result = self.sync()
        self.assertEqual((result.returncode, self.config.read_bytes(), self.log('systemctl.log')), (1, before, ['restart mesh-iroh-relay.service']))
        (self.inbox / 'hands.json').write_text('{')
        (self.inbox / 'fleet.json').unlink()
        result = self.sync()
        self.assertEqual((result.returncode, self.config.read_bytes(), len(self.log('systemctl.log'))), (1, before, 1))
        self.assertIn('hands: roster signature verification failed', result.stderr)

    def test_a_newer_roster_changes_the_list_and_a_revoked_node_leaves(self):
        self.list_sources(self.roster('hands', 'hands', [A, B], serial=2), self.roster('fleet', 'fleet', [C]))
        self.sync()
        self.list_sources(self.roster('hands', 'hands', [A, B], serial=3, revoked=[A]), self.roster('fleet', 'fleet', [C]))
        self.assertEqual(self.sync().returncode, 0)
        self.assertEqual((module().allowlisted(self.config.read_text()), self.log('systemctl.log')),
                         ([B, C], ['restart mesh-iroh-relay.service'] * 2))

    def test_nothing_verified_leaves_a_fresh_relay_closed(self):
        self.list_sources(self.roster('hands', 'hands', [A]))
        (self.inbox / 'hands.json').unlink()
        before = self.config.read_bytes()
        result = self.sync()
        self.assertEqual((result.returncode, self.config.read_bytes(), self.log('systemctl.log')), (1, before, []))

    def test_a_relay_that_does_not_come_back_gets_the_previous_config(self):
        self.list_sources(self.roster('hands', 'hands', [A]))
        before = self.config.read_bytes()
        (self.root / 'relay-dead').touch()
        result = self.sync()
        self.assertEqual((result.returncode, self.config.read_bytes()), (1, before))
        self.assertEqual(self.log('systemctl.log'), ['restart mesh-iroh-relay.service'] * 2)

    def test_a_refused_allowlist_is_tried_again_only_when_ids_or_config_change(self):
        self.list_sources(self.roster('hands', 'hands', [A]))
        before = self.config.read_bytes()
        (self.root / 'relay-dead').touch()
        first, second = self.sync(), self.sync()
        self.assertEqual((first.returncode, second.returncode), (1, 1))
        self.assertEqual((self.config.read_bytes(), self.log('systemctl.log')),
                         (before, ['restart mesh-iroh-relay.service'] * 2))
        self.assertIn('not tried again', second.stderr)
        self.list_sources(self.roster('hands', 'hands', [A, B], serial=2))
        self.assertEqual(self.sync().returncode, 1)
        self.assertEqual(self.log('systemctl.log'), ['restart mesh-iroh-relay.service'] * 4)
        self.config.write_bytes(b'# another template\n' + before)
        self.assertEqual(self.sync().returncode, 1)
        self.assertEqual(self.log('systemctl.log'), ['restart mesh-iroh-relay.service'] * 6)

    def test_a_failed_restart_puts_the_previous_config_back(self):
        self.list_sources(self.roster('hands', 'hands', [A]))
        before = self.config.read_bytes()
        (self.root / 'restart-fails').touch()
        result = self.sync()
        self.assertEqual((result.returncode, self.config.read_bytes(), self.log('systemctl.log')), (1, before, []))

    def test_import_stores_only_a_known_source_and_only_a_whole_envelope(self):
        self.list_sources(self.roster('hands', 'hands', [A]))
        before = (self.inbox / 'hands.json').read_bytes()
        command = ('import', '--inbox', self.inbox, '--sources', self.sources)

        def send(name, data):
            return self.tool(*command, env=dict(self.env, SSH_ORIGINAL_COMMAND=name), input=data)
        self.assertNotEqual(send('other', before.decode()).returncode, 0)
        self.assertNotEqual(send('hands; rm -rf /', before.decode()).returncode, 0)
        self.assertNotEqual(send('hands', '{').returncode, 0)
        self.assertNotEqual(send('hands', 'x' * (1 << 21)).returncode, 0)
        self.assertEqual((self.inbox / 'hands.json').read_bytes(), before)
        newer = json.dumps({'roster': {'domain_id': 'hands', 'serial': 9}, 'signature': 'hands signed'})
        self.assertEqual(send('hands', newer).returncode, 0)
        self.assertEqual((self.inbox / 'hands.json').read_text(), newer)

    def test_push_sends_a_changed_roster_and_once_more_after_a_day(self):
        roster = self.inbox / 'roster.json'
        roster.write_text('one')
        config = self.root / 'push.json'
        config.write_text(json.dumps({'relay': 'relay-roster@relay.example.com', 'identity': '/unused/key',
                                      'sources': [{'name': 'hands', 'path': str(roster)}]}))
        push = lambda: self.tool('push', '--config', config, '--state', self.state)
        self.assertEqual(push().returncode, 0)
        self.assertEqual(self.log('ssh.log'), ['hands'])
        self.assertEqual((self.root / 'ssh.log.in').read_text(), 'one')
        self.assertEqual(push().returncode, 0)
        self.assertEqual(self.log('ssh.log'), ['hands'])
        roster.write_text('two')
        self.assertEqual(push().returncode, 0)
        self.assertEqual((self.log('ssh.log'), (self.root / 'ssh.log.in').read_text()), (['hands', 'hands'], 'onetwo'))
        state = json.loads(self.state.read_text())
        state['hands']['at'] = 0
        self.state.write_text(json.dumps(state))
        self.assertEqual(push().returncode, 0)
        self.assertEqual(self.log('ssh.log'), ['hands'] * 3)

    def test_a_push_that_fails_is_tried_again_next_time(self):
        roster = self.inbox / 'roster.json'
        roster.write_text('one')
        config = self.root / 'push.json'
        config.write_text(json.dumps({'relay': 'relay-roster@relay.example.com', 'identity': '/unused/key',
                                      'sources': [{'name': 'hands', 'path': str(roster)}]}))
        self.env['SSH_EXIT'] = '255'
        self.assertEqual(self.tool('push', '--config', config, '--state', self.state).returncode, 1)
        self.assertFalse(self.state.exists())
        del self.env['SSH_EXIT']
        self.assertEqual(self.tool('push', '--config', config, '--state', self.state).returncode, 0)
        self.assertEqual(self.log('ssh.log'), ['hands', 'hands'])


if __name__ == '__main__':
    unittest.main()
