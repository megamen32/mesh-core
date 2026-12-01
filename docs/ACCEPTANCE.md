# T13 fleet acceptance, 2026-11-30

Four disposable instances on server-100, vusa, fi and vpn2 used one signed
roster. Ordered succession used the default two-second interval, three misses
and ten-second return hold. Each member computed ownership locally. SSH
installed the fixture, injected faults and read results. The observer on fi
received successive snapshots over one connection.

| Scenario | Expected | Measured | Result | Open issues / scope |
| --- | --- | --- | --- | --- |
| A. Home disappears | An edge takes the role within 8 s. | fi observed server-100 → vusa in **7.278 s**, at 3 misses. | PASS | A disposable server-100 endpoint represented the home LAN. |
| A. Home returns | Hold the recovered candidate for ≥10 s from first successful probe. | **18.353 s** from lifting isolation, **11.538 s** from observed recovery to role return. | PASS | Restoring connectivity and observing recovery take additional time. |
| B. Own relays available | Both directions use own paths. | fi → vusa 263.310 ms, reverse 208.046 ms, both via vusa. | PASS | Edge-to-edge probe. |
| B. vpn2 stopped | Both directions survive. | 199.092 / 212.588 ms via vusa. | PASS | Same endpoints as baseline. |
| B. vpn2 and vusa stopped | Both directions use fi. | 179.724 / 186.455 ms via fi. | PASS | Last own relay. |
| B. All own relays stopped | Both directions reach the peer over public fallback. | 666.217 / 569.131 ms via aps1-1.relay.n0.iroh.link. | PASS | All three own services restored to active. |
| C. Placement and retry | Reachable node receives plan. One effect per task ID after worker death. | fi → vusa for both retries. Before-effect death: 1 execution on vusa. After-receipt death: 1 execution on fi. | PASS | Caller-supplied reachability and shared fixture receipts. |
| D. Peer, central, nested | Surviving members take roles and child gossip advances during parent loss. | 4/4 T10 tests in 17.21 s, including legacy roster coverage. Child sample advanced 5,006 ms during outage. | PASS | Simulated time and loopback. |

## Reproduce on server-100

Use the three operator SSH destinations in the script, passwordless local sudo,
systemd with per-service IP filtering, Node, Python and the four Linux
executables from the tested revision. The mounted design spec was absent at
the supplied path. Expectations follow the owner's T13 scenarios and the
repository's roster, relay, architecture and modes documentation.

```sh
export CARGO_BUILD_JOBS=2
# Point CARGO_TARGET_DIR at an existing target directory to reuse its build.
export CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$PWD/target}"
cargo build --locked --features transport-iroh --bins
python3 scripts/t13-accept.py --bin-dir "$CARGO_TARGET_DIR/debug" A B C D
```

Choose individual scenario letters to rerun only those faults. A denies all IP
traffic to the disposable home mesh-node's systemd cgroup, including its
existing relay path. A 45 s timer lifts that filter and each node unit has a
240 s lifetime. The other home hosts (44, 88, HAOS) were outside the test
domain. Their production connectivity, host routes, SSH and Tailscale stayed
in service. The first measurement polled snapshots through separate SSH
connections and observed 8.048 s to failover and 14.185 s to return. That run
missed the eight-second observation bound.

B keeps the same pair of relay-only ping endpoints across all outages and
checks both directions against the remaining relay URLs. Each stopped relay
has its own 12-minute restoration timer. The initial URL checker rejected
iroh's absolute DNS name with a trailing dot even though both public-path
pings returned. The runner now recognizes the pinned iroh public relay names.

C uses the private Unix service and the real Node client. Its caller supplies
the reachable edge inventory, then removes fi on retry. Two fixture workers
share a receipt directory. One exits before execution or after recording the
effect and receipt but before acknowledgement. The second receives the same
task ID. The test counts effects and reads back the executing node. These two
specific crash points exercise caller-owned idempotency. The mesh-core
placement API itself only returns a plan.

D runs the original T10 tests. Peer and central advance simulated time. Nested
uses four real loopback processes, separate signed rosters and fresh gossip
samples during the parent outage.

## Operational limits

vpn2's public relay endpoint has a documented direct reachability problem
from the home LAN. Operator SSH used its tailnet address. Relay paths via
VPSs commonly add 200–300 ms RTT. GPTAdmin still defaults to Raft and
`mesh_mode=ordered` is opt-in. This run covered the temporary domain and
fixture workloads. Production consumer migration and a physical home outage
remain outside its evidence. The public fallback used external relay
infrastructure for transport after the last own relay stopped.

## A2. Real home uplink cut, 2026-12-01

The OpenWrt router was managed over LAN at `192.168.2.1`. The test added one
temporary fw4 rule to `forward_lan`, matching `br-lan` to `wan` and leaving the
router's own input path unchanged. A five-minute `setsid` restore and a cron
restore scheduled for seven minutes were armed and verified before the cut.
The router restored the rule at `20:40:14Z`. The temporary rule and cron entry
were then removed and the three production relay units were active.

The first physical attempt is invalid. Its `RuntimeMaxSec=900` disposable
units expired at about `20:07:50Z`, before the cut at about `20:08:36Z`.
Its evidence is retained outside the repository under
`/mnt/project-files/mesh-core-t13b/evidence-attempt1-expired-units`.

The second physical attempt ran with all four disposable units active when
the cut began at approximately `20:35:13Z`. Its owner timelines were already
flapping before the cut. For example, fi had selected vusa at `20:34:48Z`
and home again at `20:35:44Z`, while vpn2 changed owners repeatedly before
the cut. This prevents attributing a later edge transition to the physical
uplink loss.

| Scenario | Expected | Measured | Result | Open issues / scope |
| --- | --- | --- | --- | --- |
| A2. Physical uplink loss | Stable home owner before cut, then an edge owner within 8 s | The cut rule was installed and the edge processes continued writing snapshots. Pre-cut owner flaps made the owner transition attribution invalid. | FAIL | No valid owner-switch latency can be claimed. |
| A2. Edge timeline and domain continuity | Edge nodes keep publishing and gossiping during five-minute loss | 150, 136, 150 and 150 owner snapshots were written by home, vusa, fi and vpn2 during the cut window. Direct gossip success was not logged separately. | PARTIAL | Snapshot publication does not prove successful gossip delivery. |
| A2. Relay connectivity | Own relay path remains usable, with public fallback as last resort | All three own relay services were active before and after the run. No path-aware `mesh-ping` sample was collected during this physical window. | UNMEASURABLE | T13 B already proves own-relay and public-fallback transport separately. |
| A2. Edge placement | `/v1/place` keeps returning a reachable plan | During the cut window, vusa returned 63/259 successful probes, fi 177/300, and vpn2 292/300. Home had no local service socket in this attempt. | PARTIAL/FAIL | The probe was a local stateless service check and its failures overlapped the pre-cut instability. |
| A2. Restore and reclaim | Home returns after the documented 10 s hold | The restore timer fired at `20:40:14Z`, but pre-cut flapping continued. A clean reclaim interval cannot be measured. | UNMEASURABLE | No valid hysteresis measurement from this run. |

The physical test therefore does not accept A2. It proves the reversible router
cut and unattended restore path, and it records continued edge process output,
but it does not prove leaderless failover on real hardware. The test-specific
units, keys, binaries, directories, router rule, cron entry and restore files
were removed after collection. The router's management path remained usable
throughout. T14 directories were outside the cleanup paths.
