# GigaAM scoped broker: opt-in lifecycle (not deployed)

`src/scoped_gigaam.rs` plans an exact `stt:gigaam-v3` worker and its
per-generation CudaBroker facade. `src/scoped_gigaam_supervisor.rs` now
implements an isolated ordered effect supervisor and actual host-local
facade launcher. `src/container/scoped_receipts.rs` now connects its receipt
adapter to the existing Pool Docker run/removal edge. The real trusted collector, atomic reservation boundary and opt-in scheduler now exist in
`src/container/scoped_admission.rs`, exercised only by isolated tests.
There is deliberately no deployed configuration. Without a verified operator
profile, the exact GigaAM class is filtered from advertisement and execution,
including direct-argv and embedded executors. Current physical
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
label. Prior generation artifacts are unresolved unless a matching durable retirement
receipt proves the scope was closed in order. Matching Docker IDs remain
unresolved until trusted reconciliation; failed/malformed list output, root
identity changes, or current live scope activity cannot be treated as clear.
It never deletes, restarts or releases an orphan.

The scoped admitted task runtime now attaches the reservation and supervisor
to actual Pool slot ownership, reuses the existing local HTTP port/health
and completion path, and routes idle/pressure reaper callbacks through the
retained scope receipts. The opt-in activation boundary is the trusted verified runtime binding on
boot, consumed by the exact public class eligibility/admission path. Require the startup inventory proof,
keep the isolated CPU admission unchanged, and verify Linux physical/GPU
effects before activation. A dedicated GPU admission policy, verified local launcher/cache,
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

## Trusted collection and atomic reservation boundary

The new trusted collector verifies the exact local pinned Docker image by
read-only inspect, the canonical owner-protected launcher checksum, the
private scope root's startup inventory, existing physical/pressure guard,
single-device Linux readings and the existing loopback broker status. The
production sample path is fixed to bounded `/proc/meminfo`,
`/proc/pressure/memory`, `/proc/pressure/io` and absolute
`/usr/bin/nvidia-smi` with exact query fields. The oldest observation time is
recorded before reads; no remote task can choose paths, commands or evidence.

Since the current broker status does not expose its physical UUID or
configured headroom, a private operator-supplied runtime binding must be
supplied by an independently verified host provisioner. It binds port,
single GPU UUID, actual broker headroom, reviewed model-cache artifact and
pinned GigaAM revision. The collector checks only the canonical snapshot
config entry metadata inside that cache, not arbitrary contents, credentials
or host files. It cannot itself prove a full sealed model artifact or
offline cold-load compatibility; those are the trusted provisioner's
prerequisites. The operator profile loader provides this binding; no production profile is
created automatically.

The reservation consumes the observation and rechecks the existing pressure
guard, private scope-root identity/absence of newly appeared artifacts, and
fresh GPU/RAM limits using the latest actual Pool slot reservations under
its mutex. Exactly one unresolved GigaAM scope per host is permitted at
this stage; concurrent observations cannot reserve another slot. Existing
GPU slots conservatively count as unleased until ownership proof exists.
The scope Plan, busy 2000 MiB/RAM Slot and profile-bound receipt record are
created under that same lock. The reservation transfers to the existing
`Supervisor<HostEffects<Adapter>>`; uncertain ownership is retained, never
freed optimistically. Tests exercise actual fake Docker inspection/inventory,
loopback fake broker status, a fake physical runner and competing observations
against the actual Pool state, including stale artifacts, changed pressure or
capacity, and wrong image digest. No real GPU, Docker daemon or broker calls
were made.

## Staged admitted-task and idle/pressure integration

`Reserved.into_runtime` now attaches the existing owned Supervisor and
ContainerReceipts to the exact Pool slot and holds its scope process through
task execution and reaping. A cold request starts the private socket first,
uses the existing Docker run receipt, checks an exact single loopback
published port and /health readiness, and sends the existing bounded HTTP
invocation. Complete responses return the busy claim to the idle slot; the
same warm scope handles another task, and the actual Pool idle reaper calls
the retained supervisor for Docker removal, broker reconciliation, then
facade shutdown and final slot release. No duplicate transport or generic
executor was added. A task deadline, truncated/failed reply, or uncertain
startup retains the reservation and attached scope; dropping the caller
does not cancel admitted execution. Ordinary idle removal cannot stop
quarantined work. Existing emergency host pressure removal is preserved,
with scoped cleanup/retries still retaining ownership until Docker is
confirmed absent, broker proof is fresh, and the owned facade exits.
Scoped retirement is separately scheduled (one outstanding waiter per
scope), so stalled scoped reconciliation does not block the ordinary CPU
job reaper. The current pressure-trip Docker removal still runs immediately;
scoped receipt finalization remains gated.

The source integration is tested by isolated fake Docker, fake physical
collector and loopback worker/broker fixtures, including cold result, warm
reuse, actual idle reaper, unknown timeout retention, and caller loss. Weak
Pool references avoid a supervisor/Pool reference cycle. A pressure trip
before an admitted scope starts, or an ambiguous launcher startup without a
complete supervisor handle, remains conservatively reserved pending trusted
reconciliation; do not recycle or force-release to speed recovery. The scheduler bounds the local admitted deadline, including startup.
Remote timeout or loss of the caller still cannot serve as evidence of
completion.

## Operator-provisioned scheduler opt-in

No default enablement, new permissions, public listener, host networking or
production deployment is supplied. The worker service can read two trusted
environment variables, set only by the host operator:
`MESH_GIGAAM_PROFILE` (absolute canonical owner-private mode 0600 JSON file)
and `MESH_GIGAAM_PROFILE_SHA256` (exact lowercase SHA-256). Both are required;
absent, malformed, changed, untrusted or incomplete input means the class is
not advertised or accepted. The schema is version 1 with exact keys
`schema,class,model,broker_model,image,scope,gpu,binding`. The fixed
class/model/broker model are `stt:gigaam-v3`, `gigaam-v3` and
`mesh-job-gigaam-v3`. The image must match the exact local pinned class.
`scope` and `gpu` use the module Config structures; `binding` supplies the
loopback broker port, GPU UUID, verified configured headroom, read-only cache
root, reviewed model revision, and cache manifest SHA-256.

The trusted provisioner reviews offline cold-load model/code artifacts and
provides the cache-root `mesh-gigaam-reviewed.json`: exact model_id
`ai-sage/GigaAM-v3`, revision `7655ad717f8122257385bb4b2f373db3697e8680`,
config_sha256 (pinned config.json digest), verified_offline true. This is
an operator attestation, not a substitute for reviewing full model code and
weights, nor an instruction to create or grant access to a cache. Its digest
is bound by the owner-private profile.

Fresh host/physical/broker proof and exact current Pool state govern class
advertisement. Dispatch recollects that evidence and atomically reserves
one exact slot or claims the known idle warm generation. Warm reuse requires
current child/socket identity and exact labelled container, and permits
only the idle lease belonging to that generation. Completed retirement
records an exclusive, fsynced marker tied to its generation; incomplete
artifacts remain a startup blocker. A pre-admission failure is distinct
internally from an unknown admitted outcome, which still retains ownership.
Existing cross-node transport conservatively reports uncertain accepted
tasks as unknown; no transport/wire change is made here. Review protocol
compatibility independently after current transport work lands.

The source path must still be reviewed against the exact current coordinator
branches and validated in the actual Linux environment before enabling:
sealed launcher/runtime artifacts, actual broker and GPU correspondence,
offline cold load, warm reuse, idle and pressure teardown, and caller loss.
No operator profile or live service change is supplied.

## Preparing the sealed deployment receipt (source-only)

The existing WhisperServer build pipeline is maintained in
ServersAdministartion under `ops/k3s-edge/whisper/build.sh <integrated-main-sha>`.
It builds a sealed candidate using the reviewed GPU base and the pinned
Compute Client revision. Before staging a new image, integrate and validate
the exact scoped CudaBroker package and heartbeat-while-loading changes;
the worker image's dependency pin and the host launcher package must point
to that **same** reviewed commit. Do not use an unpinned branch or allow the
original CudaBroker dependency to silently replace the scoped package. The
host launcher is a reviewed sealed executable named `gigaam-scope`; its only
operation is invoking the reviewed scoped facade module with the fixed
planner argv. Its host installation remains an operator-owned action.

After the approved build and independent verification, the operator provides
a JSON receipt with these exact fields to the pure formatter
`scripts/gigaam-release-plan.py` on stdin:

- `whisper_commit`, `cudabroker_commit`: exact integrated source SHAs.
- `image`: exact local Docker image ID (`sha256:...`);
  `image_whisper_commit`, `image_cudabroker_commit`: independent image build
  receipt commits, matching reviewed source.
- `launcher_cudabroker_commit`, `launcher_sha256`: sealed launcher package
  commit matching the same CudaBroker source, and executable digest.
- `launcher`, `state_root`, `model_cache`: reviewed normalized absolute
  paths. Launcher name and disjoint cache/root match planner contract.
- `config_sha256`: verified config.json SHA-256 of the pinned model revision.
- `broker_port`, `gpu_uuid`, `broker_headroom_mb`: operator-verified existing
  local single-GPU broker binding.
- `offline_cold_load_verified`, `single_gpu_broker_verified`: independently
  established, explicit true assertions. Never fill these based solely on a
  dry run, file existence or this formatter.

The formatter emits exact serialized manifest/profile bytes, the profile
digest and the matching immutable JobClass object. It performs no
installation, file writes, host commands, runtime verification or
deployment. Output is a formatting plan, not proof of any receipt claim.
The existing scoped collector still verifies actual host state before
eligibility; its operator file ownership, cache, launcher and exact image
checks remain mandatory. The plan's modest fixed pressure/resource
thresholds supplement rather than replace the existing physical guard.
Preview and review on the approved host before separately installing a
profile, manifest or job configuration; never use a synthetic test receipt
for production. The script deliberately does not produce service env edits,
Docker commands, permissions changes or an activation script. Its isolated
tests check exact serialization, consistent source/artifact pins, rejected
missing review/bad paths and refusal of arbitrary runtime overrides.
