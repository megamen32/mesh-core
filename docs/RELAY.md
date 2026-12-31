# Edge relay
Three owner relays listen on TCP 7443 for TLS and UDP 7842 for QUIC
address discovery (measured 2026-11-30, hostnames replaced with
examples). Keep all three URLs in the
[fleet config](ARCHITECTURE.md#public-key-ping-over-iroh)
so iroh can select a working relay from each network.
| Relay URL | HTTPS from the home hub on the home LAN |
| --- | --- |
| `https://relay-a.example.com:7443` | Certificate verified, HTTP 200. |
| `https://relay-b.example.com:7443` | Connection timed out before TLS. |
| `https://relay-c.example.com:7443` | LAN DNS corrected after T2b. The [T3 run](LAN_DOWN_TEST.md#live-run-on-2026-11-30) verified HTTPS and relay pings through it. |
Operator SSH can use the tailnet. Relay clients use the public DNS names
and the services start independently of Tailscale.
The captive
portal HTTP listener binds to an ephemeral loopback port. The service uses
a dynamic unprivileged UID, a 300 MiB memory limit and automatic restart.
A relay admits the nodes of the signed rosters only, never everyone: the
template ships closed and the allowlist follows the rosters (see below).
## Install on an x86-64 edge
For another x86-64 Linux edge, reuse the static iroh-relay 1.5.0 executable
from a verified installation. Compare its SHA-256 before and after copying
and check `iroh-relay --version` on the destination.
To rebuild, use the build host with a musl C toolchain and the Rust
`x86_64-unknown-linux-musl` target. From the mesh-core checkout:
```sh
CARGO_BUILD_JOBS=2 CARGO_TARGET_DIR="$PWD/target/edge" CARGO_PROFILE_RELEASE_STRIP=symbols \
  cargo install iroh-relay --version '=1.5.0' --locked --features server \
  --target x86_64-unknown-linux-musl --root "$PWD/target/stage"
target/stage/bin/iroh-relay --version
```
The template `deploy/relay/iroh-relay.toml` listens on TCP 8443 and UDP
7842 and serves metrics on `127.0.0.1:9090`. Verify these ports are free
with `ss -lntu`. Check the active firewall; permit the TCP and the UDP
port if the input rules block them. The certificate is a Certbot lineage
matching the public hostname; `relay.example.com` below stands for it.
Replace the lineage in the unit and in the renewal hook.
Copy the binary and the files from `deploy/relay/` to a temporary
directory on the VPS. From that directory as root:
```sh
install -D -m 0755 iroh-relay /opt/mesh/iroh-relay
install -D -m 0755 relay_allowlist.py /opt/mesh/relay_allowlist.py
install -D -m 0644 iroh-relay.toml /etc/mesh/iroh-relay.toml
install -m 0644 mesh-iroh-relay.service mesh-iroh-relay-allowlist.service mesh-iroh-relay-allowlist.timer \
  /etc/systemd/system/
install -D -m 0755 renew-mesh-iroh-relay /etc/letsencrypt/renewal-hooks/deploy/renew-mesh-iroh-relay
systemctl daemon-reload
systemctl enable --now mesh-iroh-relay
systemctl is-active mesh-iroh-relay
ss -lntu | grep -E ':(8443|7842) '
```
systemd reads the certificate and private key with `LoadCredential` on each
start. Certbot's deploy hook restarts the running relay after successful
renewal of its lineage. Check startup errors with
`journalctl -u mesh-iroh-relay -n 20`.
## Allowlist from the signed rosters
iroh-relay reads `[access] allowlist` from its config at start and admits
only those node ids. Nobody edits that list: it is the union of the node ids
in the signed rosters, and it changes when a roster changes.
1. **Publish:** on the host that publishes a roster, `relay-roster-push`
   sends the file to the relay over SSH when its bytes changed (and once a
   day again, so a copy lost on the relay heals).
2. **Import:** the publisher's key may run one command on the relay:
   `relay_allowlist.py import` stores the bytes under the source's name.
3. **Sync:** every minute `mesh-iroh-relay-allowlist` verifies each stored
   roster with `mesh-roster verify` and the domain public key, keeps the ids
   of the newest roster seen per source, writes their union into the relay
   config and restarts the relay only when the list changed.
A roster that is missing, broken or older than the one applied leaves the
last good ids of its source in place. An empty union is never written, so
the list is never empty and never "everyone". A relay that does not come
back after the change gets its previous config, and that allowlist is not
tried again until the ids or the config around the list change. Each run that
kept a source on old data exits non-zero and names the source in the journal.
### On the relay
`mesh-roster` must read the rosters the publisher signs: a build older than
the publisher's fails on a `mesh-roster/2` roster with `missing field
version`. Copy the publisher's build the same way as the relay binary:
```sh
install -m 0755 mesh-roster /opt/mesh/mesh-roster
/opt/mesh/mesh-roster 2>&1 | head -1
```
Create the import user with an inbox, then write
`/etc/mesh/relay-allowlist-sources.json` from
`deploy/relay/relay-allowlist-sources.json`: one `{name, pubkey, path}` per
roster. `pubkey` is the domain public key the roster is verified against
(`domain.key.pub` of the publish directory, or `domain_pubkey` of the
node's `meshd.toml`); `path` is where `import` stores the roster. A roster
the relay host already has, such as the roster of its own node, is one
more source with its local path.
```sh
useradd --system --home-dir /var/lib/relay-roster --shell /bin/sh relay-roster
install -d -m 0750 -o relay-roster -g relay-roster /var/lib/relay-roster
install -d -m 0755 -o root -g root /var/lib/relay-roster/.ssh
install -d -m 0755 -o relay-roster -g relay-roster /var/lib/relay-roster/inbox
install -m 0644 relay-allowlist-sources.json /etc/mesh/relay-allowlist-sources.json
systemctl enable --now mesh-iroh-relay-allowlist.timer
```
The publisher's public key goes to `/var/lib/relay-roster/.ssh/authorized_keys`
(root, mode 0644) with a forced command and `restrict`, so that key can
store a roster and nothing else:
```
restrict,command="/usr/bin/python3 /opt/mesh/relay_allowlist.py import --inbox /var/lib/relay-roster/inbox --sources /etc/mesh/relay-allowlist-sources.json" ssh-ed25519 AAAA… relay-roster-push
```
### On the publisher
Generate a key pair for the push, add the relay's host key to
`/root/.ssh/known_hosts` (`ssh-keyscan relay.example.com`), and write
`/etc/relay-roster-push.json` from `deploy/relay/relay-roster-push.json`:
the import user at the relay, the key file, and one `{name, path}` per
roster this host publishes. The names are the relay's source names.
```sh
install -D -m 0600 id_ed25519 /etc/relay-roster-push/id_ed25519
install -m 0644 relay-roster-push.json /etc/relay-roster-push.json
install -m 0644 relay-roster-push.service relay-roster-push.timer /etc/systemd/system/
systemctl daemon-reload
systemctl enable --now relay-roster-push.timer
```
### Checks
```sh
systemctl start relay-roster-push && journalctl -u relay-roster-push -n 10
systemctl start mesh-iroh-relay-allowlist && journalctl -u mesh-iroh-relay-allowlist -n 10
grep -A3 '^\[access\]' /etc/mesh/iroh-relay.toml
systemctl list-timers | grep -E 'relay-roster-push|mesh-iroh-relay-allowlist'
```
A sync prints `allowlist now has N node ids` when it changed the list.
A run that exits 1 prints the source and the reason: the file is not there
yet, the signature does not verify with the configured key, or the roster
is older than the one applied. The relay keeps serving with the list it has.
## Verify the data path
The relay admits roster nodes only, so two roster nodes are needed. For a
temporary pair, publish a roster that lists their node ids (create each key
with `mesh-roster keygen --key node.key`), deliver it as above and wait
until both ids are in the relay's config. Put this config on **both** test
nodes:
```json
{
  "relays": ["https://relay.example.com:8443"],
  "use_n0_public_relays": false,
  "relay_only": true
}
```
For temporary nodes add `key_path` pointing inside a private temporary
directory. Start `mesh-ping --config relay.json serve` on one host.
On the other run `mesh-ping --config relay.json ping <printed-node-id> --count 3`.
Each reply must show `path=relay` and the configured URL. To verify another
relay, replace the URL on both endpoints and run from two hosts that can
reach that relay by its public name. Remove the temporary keys, roster and
binary after the check. Production nodes can omit `relay_only`
to retain direct paths.
