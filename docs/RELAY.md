# Edge relay

Fleet endpoints can use `https://vusa.bezrabotnyi.com:7443`. The TLS relay
listens on TCP 7443 and QUIC address discovery on UDP 7842. The captive
portal HTTP listener binds to an ephemeral loopback port. The service uses
a dynamic unprivileged UID, a 300 MiB memory limit and automatic restart.

## Install on an x86-64 edge

Build on server-100 with a musl C toolchain and the Rust
`x86_64-unknown-linux-musl` target. From the mesh-core checkout:

```sh
CARGO_BUILD_JOBS=2 CARGO_TARGET_DIR="$PWD/target/edge" CARGO_PROFILE_RELEASE_STRIP=symbols \
  cargo install iroh-relay --version '=1.5.0' --locked --features server \
  --target x86_64-unknown-linux-musl --root "$PWD/target/stage"
target/stage/bin/iroh-relay --version
```

Verify both ports are free with `ss -lntu`. Check the active firewall;
permit TCP 7443 and UDP 7842 if the input rules block them. The vusa
configuration uses its existing Certbot lineage. For another VPS, replace
the lineage in both the unit and renewal hook, verify the certificate
covers that VPS hostname, then add its HTTPS URL to clients' `relays` array.

Copy the binary and the three files from `deploy/relay/` to a temporary
directory on the VPS. From that directory as root:

```sh
install -D -m 0755 iroh-relay /opt/mesh/iroh-relay
install -D -m 0644 iroh-relay.toml /etc/mesh/iroh-relay.toml
install -m 0644 mesh-iroh-relay.service /etc/systemd/system/
install -D -m 0755 renew-mesh-iroh-relay /etc/letsencrypt/renewal-hooks/deploy/renew-mesh-iroh-relay
systemctl daemon-reload
systemctl enable --now mesh-iroh-relay
systemctl is-active mesh-iroh-relay
ss -lntu | grep -E ':(7443|7842) '
```

systemd reads the certificate and private key with `LoadCredential` on each
start. Certbot's deploy hook restarts the running relay after successful
renewal of its lineage. Check startup errors with
`journalctl -u mesh-iroh-relay -n 20`.

## Verify the data path

Put this config on **both** test nodes:

```json
{
  "relays": ["https://vusa.bezrabotnyi.com:7443"],
  "use_n0_public_relays": false,
  "relay_only": true
}
```

For temporary nodes add `key_path` pointing inside a private temporary
directory. Start `mesh-ping --config relay.json serve` on server-100.
On server-44 run `mesh-ping --config relay.json ping <printed-node-id> --count 3`.
Each reply must show `path=relay` and the vusa URL. Remove the temporary
keys and binary after the check. Production nodes can omit `relay_only`
to retain direct paths.
