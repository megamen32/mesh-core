# GigaAM scoped broker: pure lifecycle planner (not enabled)

`src/scoped_gigaam.rs` plans an exact `stt:gigaam-v3` worker and its
per-generation CudaBroker facade. `src/scoped_gigaam_supervisor.rs` now
implements an isolated ordered effect supervisor and actual host-local
facade launcher. `src/container/scoped_receipts.rs` now connects its receipt
adapter to the existing Pool Docker run/removal edge. The only current
attachment call is an isolated test: there is deliberately no live class
activation, GPU-admission call site, or deployed configuration. The exact
GigaAM class is filtered from job advertisement and execution (including
direct-argv executors) until that independent admission path is reviewed. Current physical
admission explicitly allows only bounded CPU workers, so a GPU class needs a
separate verified admission policy; do not bypass that gate.

The trusted supervisor will need to provide, independently of remote task
payloads:

- a locally verified sealed worker image identified by SHA-256 digest;
- a verified immutable launcher artifact named `gigaam-scope` with the
  recorded SHA-256, bound to the reviewed CudaBroker scoped facade package and
  sealed Python interpreter; the wrapper runs only
  `python -m cudabroker.scoped_gigaam` with the planner's fixed arguments;
- a verified canonical, owner-private generation root; new OS randomness, an
  exclusive fresh generation directory (0700), and a matching live facade
  with socket0600; no reusing stale socket/marker or changing permissions;
- the exact already-authorized GigaAM model cache (read-only, not a general
  filesystem share), a coherent host GPU/broker admission decision, pinned
  image verification, current physical RAM headroom and pressure guard,
  successful orphan scan of previous labelled containers and scope generations.

The planner only permits the exact model, 2000 MiB VRAM, bounded 4–10 GiB RAM,
one task at a time, <=120 s idle unload, HTTP JSON /mesh/gigaam at port 9000,
and fixed worker command `mesh-provider --port 9000`. It constructs the
socket-only read-only Docker bind mount and `CUDABROKER_UNIX_SOCKET`; the
separate preapproved model-cache directory is mounted read-only at the generic
container-local `/run/mesh-gigaam-model-cache`. The worker uses fixed
`HF_HOME=/run/mesh-gigaam-model-cache` and `HF_HUB_OFFLINE=1`, so the
approved prepopulated Hugging Face cache layout and reviewed model-code files
must be accessible for the pinned GigaAM revision. Confirm cold load with the
actual sealed runtime and read-only cache before deploying; missing or
write-required cache artifacts are an admission blocker, not authority to
make the host cache broadly writable. No supplied
`docker_args` or `env` overrides, host networking, privileged flag, or
arbitrary worker/launcher commands. Container startup still uses the existing
job budget and local loopback port publication; the existing GPU access flag
is not a physical device or broker admission proof.

## Required effects integration

1. Reserve a slot only after independently verified physical + broker
   headroom, pressure guard, pinned local image and complete orphan inventory.
   Verify file digests/canonical ownership against replacement at execution
   time. The planner's evidence booleans are inputs to the pure decision,
   not authentication or a permission grant. Determine an exact eligible GPU
   mapped to the existing broker; do not assume all host devices share one
   admission budget.
2. Allocate a fresh UUID and private directory, exclusively create and start
   the pinned facade. Verify its actual socket identity and child liveness.
   Refuse any stale socket, prior marker or ambiguous predecessor. Mount
   only the assigned socket into this generation; don't use a static shared
   socket across warm slots or successor containers.
3. Start Docker only after the verified socket is ready, then attach its
   lifecycle to the existing slot. Check liveness while invoking the worker.
   A failed/truncated start response or task is quarantined; never create
   a second generation or drop its reservations automatically.
4. Ordinary reaping applies only to idle work. Preserve existing emergency
   pressure-trip behaviour, but even then retain the facade and reservation
   until the actual container is confirmed gone (no pending Docker run) and
   host broker reconciliation proves no live/unknown leases. Stop only the
   exact facade child. Retain generation marker for recovery inventory;
   no automatic orphan cleanup or force release. Failure of the facade
   itself quarantines the generation instead of restarting it.
5. Recover only through operator-owned reconciliation of container identity,
   prior generation markers and trusted broker ownership. Any incomplete
   inventory or unresolved orphan prevents new GigaAM scope admission.

The pure lifecycle refuses out-of-order operations including Docker before
socket readiness, scope retirement before confirmed Docker removal + broker
reconciliation, normal reaping of busy/unknown work, restarting retired
generations or reusing stale predecessor scopes. It also models the existing
host pressure-trip safety path separately without releasing unknown work.

## Isolated effect supervisor

`Supervisor<HostEffects<ContainerReceipts>>` is the tested transition boundary
for a single generation. Its immutable Plan fixes the exact scope launcher
and Docker argv. LocalFacade verifies the canonical executable, file ownership
and permissions, pinned SHA-256, and trusted ancestor directory chain
immediately before execution, exclusively allocates the private 0700 directory,
then starts the fixed launcher argv without inherited environment or shell
parsing. Readiness requires the matching owner-private marker, socket mode
0600, and still-live owned child; a changed socket inode, lost child, stale
directory, or checksum mismatch fails closed. The only allowed shutdown is
SIGTERM directed to that owned child after Docker and broker receipt checks;
timeout or stale socket retains the generation for reconciliation, with no
force-kill, lease release, or unlink by the supervisor. Root and the
supervisor's own host UID are trusted installation principals; use a sealed
absolute interpreter in the launcher and do not give worker containers access
to its code or parent directories.

The scoped Pool receipt adapter uses the actual existing Docker-run/live
tracking and removal confirmation paths. It attaches to an already reserved
exact slot; ordinary reaping and pressure removal retain the scoped resource
reservation even when Docker confirms absence. It rejects scope release
while any Docker run is still live, or a task is busy outside a genuine
pressure trip. It verifies fresh bounded JSON status from the existing host
loopback broker and requires both active and queued leases for that UUID's
allocated client/worker identity to be absent. Only an actual retired
Supervisor (owned process stopped, marker retained) and matching Pool
receipts may finally free the slot. False/unknown/error receipts neither
stop the scope nor release the slot. LocalFacade waits on a blocking
supervisor thread, never the async reactor. The isolated regressions exercise
fake launcher/Docker faults and a real bounded Unix-socket fixture with
fake Docker receipts, without any Docker command or live broker.

The staged read-only startup inventory checks the canonical private scope
root before and after listing Docker containers with the exact GigaAM profile
label. All prior generation artifacts and all matching Docker IDs are
unresolved until trusted reconciliation; failed/malformed list output, root
identity changes, or current live scope activity cannot be treated as clear.
It never deletes, restarts or releases an orphan.

Next: wire the tested scoped receipt adapter into the existing admitted task
lifecycle (`Pool::start_http` and completion/pressure callbacks) and require
that startup inventory proof on boot, keeping the existing isolated CPU
admission unchanged. A dedicated GPU admission policy, verified local launcher/cache,
and actual eligible host status are prerequisites of any attach call; a
raw class or config entry cannot advertise or run. No alternative argv
executor may bypass this scope. Test actual
GPU headroom and broker admission on eligible hosts through the normal
authorized worker deployment, after separate review. No live changes or
permission changes are part of this planner.


## Exact GPU-admission policy (pure, not activation)

`src/scoped_gpu_admission.rs` evaluates only the exact scoped class using
trusted host-local inputs. It parses the pinned broker's actual loopback
`/v1/status` schema (GPU total/free/sample timestamp, active and evicting
lease footprints, queue) and requires that no broker queue is already waiting.
Unknown or duplicate footprints are not reclaimable. The broker's model
registration ledger must be present: if the dedicated `mesh-job-gigaam-v3`
registration already exists, its scoped client identity, declared 2000 MiB,
priority 10, no CPU fallback and 120-second TTL must match exactly. A stale
or conflicting registration or oversized reservation blocks this class;
the first legitimate acquire may register it if absent. It compares those
values to a fresh, bounded single-device NVIDIA query
`uuid,memory.total,memory.free,utilization.gpu` and the Linux
MemAvailable/SwapTotal/SwapFree and full memory/I/O PSI avg10 samples. A
multi-device aggregate broker status is not evidence of the exact CUDA
device: require the configured UUID and matching single-device total,
verified broker configuration and headroom. The broker's status and the
physical sample must be under five seconds old; timestamp the oldest observed
host sample before collecting its bounded read sequence. Reject future,
missing, malformed, stale or incompatible observations.

Independent host proof must match the exact local image digest and launcher
checksum, preverified offline model cache, owner-private scope root, existing
pressure guard, known broker configuration/headroom (at least 512 MiB), and
completed, reconciled startup inventory observed within thirty seconds. The
policy checks the minimum of physical free VRAM, broker free VRAM and total
minus every reserving broker footprint, conservatively subtracts pending
Pool GPU reservations whose official broker lease is not yet proven, and
requires 2000 MiB plus configured headroom. Pool VRAM/RAM budget, actual RAM
floor, swap, GPU utilization, memory PSI and I/O PSI are separate gates.
Missing data fails closed; do not reclaim evicting or unmeasured allocations.

The result is an exact 2000 MiB **Pool** reservation amount and a bounded
freshness deadline, not a lease or an authorization grant. Re-check this
proof atomically with current Pool state at reservation and before starting
the scoped generation; the worker still obtains its official cancellable
CudaBroker lease through the scoped Unix socket before loading model weights.
Never create a competing host GPU lease for this preliminary admission or
use its result to override the existing CPU-only physical admission or host
pressure-trip safeguards.

The current implementation includes pure fixture-tested policy and the
previously isolated receipt supervisor, not actual admission collection or
Pool activation. The exact class is still excluded from job advertisement,
warm classes and all execution paths. The trusted host effects collector,
startup reconciliation and atomic checked reservation/lifecycle connection
must be reviewed and tested together on an eligible single-CUDA host before
enabling the class. No production config or deployment is supplied.
