# Changelog

## Unreleased

- meshd: keep busy entry nodes healthy, bound readiness probes separately, honor the full probe budget on reused connections, and compare leader IDs by parsed identity.
- meshd: optional SNI passthrough over iroh, application readiness and external TLS checks, standby routing and configurable stream capacity.
- meshd: release vanished entry connections with TCP keepalive, allow external-only checks, give TLS probes six seconds, and restore 32 KiB buffers for mesh streams.
