# Specifications

This directory contains the machine-checkable specifications for FlexRAID.
CUE describes valid data and system states; Go implements the operations that
produce, recover, and maintain those states.

## Files

- `object_namespace.cue`: the structure of persisted Object Headers.
- `namespace_integrity.cue`: cross-Object constraints for a reconstructed Namespace.
- `layout.cue`: parameterized placement geometry selection, capacity, and persisted stripe-layout integrity.
- `physical_layout.cue`: physical layout reconstructed from LayoutID.
- `distribution.cue`: Distribution Stripe / Chunk structure, Version validity, recoverability, watermark selection, and identity ownership.
- `write.cue`: Write-start eligibility derived from the Object lock observation, watermark, and all recognized physical Versions; commit ordering and the incremental in-memory selected-Version transition for only the updated Stripes.
- `durability.cue`: Fsync durability required to reconstruct the same logical file state through ordinary Read after cache loss.
- `operation_flows.cue`: observable FUSE → Management → Orchestration → Distribution → IO call/effect constraints for Read, Write, Flush, Fsync, Open, and Release, including cache, sync-mode, Dirty-state, duplicate-sync, and clean-sync conditions. CUE fixtures validate representative traces; Go tests can later provide recorded runtime traces against the same contract; the current fixtures are specification examples, not runtime measurements.
- `writeback.cue`: Dirty-triggered FIFO writeback candidates (duplicates allowed), quiet-period coalescing for recently modified Objects, Dirty-State-only truth, dequeue-time Dirty recheck, pre-commit synchronization of the committed Version, Stripe 0-last durable commit, Fsync queue independence, shared Object / Stripe lock serialization, independent Writeback and Cleanup workers, and Management-owned initial Writeback-before-Cleanup priority.
- `object_cache_resolution.cue`: distinct cache contracts for Initialize, Read, Write, and Sync; the paired Object watermark / per-Stripe DirtyState transition; shared read-through behavior for requested Stripes.
- `cache_lifecycle.cue`: Runtime Object Cache eviction eligibility and the implementation-independent memory bound.
- `concurrency.cue`: lock-dependency forests, Object lock groups, Orchestration map synchronization, acquisition / release order, mutation overlap, concurrent mutation safety, and the complete lock scope for a multi-Stripe commit.
- `api_lock_contracts.cue` / `api_lock_contracts.json`: the lock scope of every exported API in the mechanically checked inventory, including explicit empty lock sets and Management-to-Orchestration delegation.
- `cleanup_recovery.cue`: Stripe recovery states, Version cleanup classification (including retained physical Stripes outside the latest logical Stripe count), and runtime cleanup eligibility decisions.
- `metrics.cue`: complete startup snapshots, per-source metric contributions, the required mutation-to-metric coverage catalog, idempotent delta delivery, contribution replacement, and aggregate consistency.
- `metrics_lifecycle.cue`: Control-to-Metrics event publication boundary, independently synchronized asynchronous aggregation, immutable read-only Health Snapshot consumption by Management, and synchronous Metrics diagnosis while Lifecycle is in Maintenance.
- `logical_object.cue`: composition of selected Distribution Versions with the recovered logical-file layout.
- `lifecycle.cue`: Lifecycle phases and transitions; OperationNature catalog (including lifecycle-only Status); parallel execution condition / Background-or-Foreground mode / Foreground response profile; Management-owned Foreground-priority admission between Background processing units; callback-scoped Foreground registration; Exclusive / Stop admission closure and drain; Bookkeeping execution between Exclusive units; AdmissionMatrix derived from the same execution conditions; phase-specific Snapshot integrity; per-Map-entry consecutive integrity-anomaly counters; and system-wide Failed conditions.
- `drive_state.cue`: per-drive physical observations, observation certainty, and derived I/O / Cleanup control permissions.
- `placement.cue`: Object placement policy, per-Stripe physical placement capacity checks, per-physical-file I/O capacity reservations and atomic per-I/O batch admission, and write outcome separation.
- `test.sh`: valid/invalid fixture runner and exported API lock-catalog validator used locally and by CI.
- `testdata/`: input fixtures for the specifications.

## Specification identifiers

A named CUE definition (`#DefinitionName`) is the identifier of a specification
constraint. Keep names stable when practical: Go comments and test comments use
them as cross-references. Split definitions when they express different
responsibilities; compose independent constraints with CUE unification (`&`).

Use the same identifier as a bracketed tag in exactly one normative AGENTS.md
item and as a comment immediately above exactly one CUE definition. The tag
omits the leading `#` from the CUE definition name. Each tagged AGENTS.md item
must have exactly one tag; split compound requirements rather than attaching
multiple identifiers. Each CUE identifier must appear exactly once in AGENTS.md.
Do not tag AGENTS.md rules that are not defined by CUE. A CUE-defined condition
is also a requirement on the Go implementation; Go tests verify that the
implementation preserves it. The one-to-one rule applies to AGENTS.md and CUE,
not to Go code: multiple functions and tests may implement or verify one spec.

A specification describes conditions that must hold. It does not describe
recovery actions such as excluding a corrupt Object, protecting data from
Cleanup, or emitting a warning. Those actions belong to the corresponding Go
runtime responsibility.

## Layout and capacity model

`#LayoutConstants` supplies `blockSize`, `stripe0ChunkSize`, `headerSize`, and
`maxChunkSize` as format parameters. `#FlexRAIDFormatConstants` fixes the
production values at 4 KiB blocks, a 4 KiB Stripe 0 Chunk, a 1 KiB Header, and a
2 MiB maximum data Chunk. The smaller fixture values used by the CUE tests keep
boundary cases compact; they do not change the production format values.

Stripe 0 always uses the format-defined size. `#PlacementGeometrySelection`
selects the smallest permitted data-dispersal count N whose Stripe 0 capacity
holds the logical file. N=2 means two-copy Mirror, whose Stripe 0 data capacity
is `stripe0ChunkSize - headerSize`; N>=3 means single-parity data dispersion,
whose Stripe 0 data capacity is `stripe0ChunkSize * N - headerSize`. If no
permitted N can hold the file in Stripe 0, the largest permitted N is selected.

For the current default N set `[2, 3]`, the Mirror threshold is 3 KiB and the
3-data/1-parity Stripe 0 capacity is 11 KiB. Files through 3 KiB use one
Mirror Stripe; files above 3 KiB through 11 KiB use one 3+1 Stripe. Above
11 KiB, StripeID 1 is added. Its per-data-Chunk size is
`min(maxChunkSize, ceil((dataSize - stripe0DataCapacity) / (blockSize * N)) * blockSize)`.
The total Stripe count is `1 + ceil((dataSize - stripe0DataCapacity) / (chunkSize * N))`.
At exactly `11 KiB + 6 MiB` (that is, `4 KiB * 3 - 1 KiB + 2 MiB * 3`),
StripeID 1 reaches 2 MiB and there are two Stripes total; above that boundary,
StripeID 2 is required. StripeID 2 and later use exactly `maxChunkSize`, and
StripeID 1 is also fixed at that maximum whenever StripeID 2 exists.

The selection inputs are parameterized by the permitted N set,
`stripe0ChunkSize`, and `maxChunkSize`; block and Header sizes come from the
format constants. `#PlacementGeometrySelection` validates the selected N,
threshold, first data-Chunk size, and total Stripe count. This result is then
bound by `#GeometryBackedObjectPlacementPlan` to the Object's logical Stripe
set and physical Layout / ChunkSize; it is not an independent advisory model.
`#GeometryBackedVersionPlacementPlan` binds that exact Stripe set to the
per-Version physical Drive assignments and capacity reservations, requiring
each assigned Drive allocation to equal that Stripe's ChunkSize. Go derives
the runtime placement with the same inputs and has independent boundary and
alternate-configuration tests.

`#StripeCapacity` records the capacity boundaries derived for a selected
layout. Recovered Stripe IDs must form a contiguous sequence starting at zero.
The derivation is Mirror: `stripe0ChunkSize - headerSize` for Stripe 0 and
`chunkSize` for each regular Stripe; Parity: `stripe0ChunkSize * dataChunks -
headerSize` and `chunkSize * dataChunks`, respectively. Physical `driveCount`
is `dataChunks + parityChunks`. `stripeCount` includes Stripe 0. For one Stripe,
the valid data-size interval is from zero through the Stripe 0 capacity. For multiple Stripes, `minimumDataSize` is the capacity
before the final Stripe and `maximumDataSize` is the capacity after it; a valid
candidate must satisfy `minimumDataSize < dataSize <= maximumDataSize`.

CUE checks alignment, layout compatibility, Stripe count, and the supplied
capacity interval. The fixture runner also instantiates the capacity formulas
with concrete fixture values and verifies the derived boundaries. The Go
placement logic and its tests must independently preserve the same formulas.
This keeps the specification independent of current numeric constants.

## Distribution ownership boundary

`#VersionOwnership` describes the canonical ObjectID → StripeID → Version key
hierarchy. `#DistributionState` is the concrete physical-state hierarchy: each
Object owns Stripe maps, each Stripe owns Version maps, and each Version stores
its physical Layout, ChunkSize, logical data length, and Chunk set through
`#StripeDataStructure` / `#VersionData`. The identifiers are not duplicated in
their child values.
`#ChunkStructure` and `#VersionValidity` describe the physical evidence and its
internal consistency. `#VersionDataMatch` ensures that the selected candidate
projection agrees field-by-field with the Version record stored in the Stripe map.
`#StripeRecoverability` distinguishes structurally valid evidence from evidence
that can reconstruct a complete Stripe. `#LatestVersionSelection` and
`#VersionConsistency` define the Stripe 0 commit watermark and per-Stripe
selection rule used when reconstructing the complete selection state. The
selection definitions use a list projection of recoverable candidates so CUE
can calculate the numeric maximum without relying on lexicographic map-key
ordering; this does not change the persisted map identity. They do not require
recomputing every Stripe selection after each foreground commit; that runtime
transition is separately constrained by `#WriteCommitSelectionTransition`.
Version numbers need not match across data Stripes. `#DistributionObjectIntegrity`
composes the actual Stripe maps with the selection model: Stripe 0 must be present, every selected data Stripe must physically exist, and every selected Version must exist in its owning Stripe and be recoverable. Physical Stripes may remain beyond the current logical layout after shrink. `#StripeCleanupClassification` classifies Versions on those extra Stripes below the Object watermark as `OldVersion`; `#VersionCleanupEligibility` allows such an OldVersion to be deleted even when it is the newest recoverable Version local to that physical Stripe. `#DistributionState` closes the ObjectID → StripeID → Version ownership hierarchy over the actual physical records. `#LogicalObjectIntegrity` then joins selected Version records to `#RecoveredObjectLayout`: every logical Stripe must exist physically and have a selected Version, while extra physical Stripes are permitted. The logical Stripe set must consist of Stripe 0 plus exactly the selected data-Stripe set, and remain contiguous from zero. Each selected logical Version must match its logical Stripe's Layout and ChunkSize. It also checks exact per-Stripe data lengths: Stripe 0
fills its available data area when later Stripes exist, intermediate data
Stripes are full, and the final Stripe contains exactly the remaining logical
data. Capacity boundaries remain parameterized by `#RecoveredObjectLayout`;
Distribution does not interpret file offsets.

Runtime Read failure does not silently fall back to another Version. If a selected
data Stripe becomes unrecoverable, that Stripe Read fails and the selected
Version is not replaced by an older candidate. If Stripe 0 becomes
unrecoverable, the Object is marked failed because its commit watermark is no
longer trustworthy; subsequent ordinary Distribution operations on that
Object fail. Version reselection is reserved for initialization and explicit
Recovery. This is
formalized by `#RuntimeReadFailure`.

The CUE selection model validates the set of recoverable Version candidates
provided as evidence. A Version contains a physical Layout, ChunkSize, logical
`dataLength`, and Chunk descriptors. A Chunk descriptor records its LayoutID
role/index and payload size; the byte-level on-disk encoding of a Chunk is not
specified by this model. Enumerating physical files and determining whether a
physical read succeeded remain runtime responsibilities. Lock acquisition
procedures, physical exclusion, cleanup execution, and runtime registry lifetime
remain Go responsibilities. CUE validates abstract dependency, acquisition,
and release constraints, but does not model mutex calls, waiting, cancellation,
or runtime lock-registry lifetime. It may accept a lock-acquired boolean as an
observation at the decision point, as cleanup eligibility does.

## Concurrent mutation and lock-scope model

`#ResourceScope` identifies an Object, one of its Stripes, or one of a
Stripe's Versions. A broader mutation scope overlaps every descendant in the
same Object. `#OperationAccess` declares mutation targets and the exact lock
instances held by an operation, and requires each mutation target to be covered
by one of that operation’s locks or an ancestor-scope lock. A lock identity
consists of its resource scope and Object / Stripe / Version identifiers. This
data-scope hierarchy is separate from the explicit lock-dependency forest.
Different lock identities may be held simultaneously even when their protected
data scopes overlap. Shared locks
may coexist, while an exclusive claim conflicts with any claim on the same lock
identity.

`#LockPathIntegrity` describes an explicit lock-dependency forest. Each node has
at most one parent; parent links stay within a domain and must move to a
strictly later priority, which excludes cycles. The logical data lock chain is
Object → Stripe → Version: an Object lock is the parent of its Stripe locks,
and a Stripe lock is the parent of its Version locks. Object locks are ordered
by ObjectID; Stripe locks are ordered by (ObjectID, StripeID). This lock
dependency is explicit and is not inferred from data ownership alone.

`#LockAcquisitionOrder` checks new acquisitions against locks still held:
within one domain, acquire parent / higher-priority locks first, then lower
layers, with ascending keys within a layer. A child lock may be acquired alone
when its parent is not held; Orchestration candidate classification may hold an Object lock; deleted-Object physical cleanup does not. Distribution acquires only the selected Stripe Version lock for each deletion unit. After a partial release, supply the remaining held
locks before validating reacquisition. `#LockReleaseOrder` checks the inverse
order and prevents releasing a parent while a held child remains; sibling
locks may be released separately.

`#DataConsistencyConcurrency` declares the complete lock set held while an
operation mutates data and verifies that each mutation is protected by an
exclusive lock on its exact resource or an ancestor. Multiple Version locks may
be held at once; their acquisition and release order follows the same dependency
and key ordering rules as every other lock. `#OperationAccess` is its operation-
level view. `#ConcurrentMutationSafety` checks two operation declarations. If
they may run concurrently and their mutation scopes overlap, their lock claims
must include at least one common lock identity where one side is exclusive. An
ancestor lock does not automatically exclude a separately acquired descendant
lock.

`#ObjectLockGroup` defines the runtime Object-lock group contract: the CUE
model checks that duplicate claims are merged by ObjectID with Exclusive
taking precedence, locks are acquired in ascending 16-byte UUID order, and
released in the exact reverse order. A
namespace-entry group includes its parent Directory and the selected entry;
HardLink operations also include the backing File Object. The runtime helper
snapshots Object pointers under `objectMapMu`, releases that map lock before
waiting, acquires the group, and revalidates namespace-entry identity.

`#HardLinkCountSnapshot` and `#HardLinkCountTransition` specify the cached
backing-File link count. Initialization derives it from reachable namespace
names; Link and Unlink update it under the backing File's exclusive Object lock, and Rename uses the same Link/Unlink transitions.
GetAttr reads the count under the same File lock and does not traverse the whole
Namespace for each metadata request.

`#OrchestrationMapLockCatalog` describes the independent synchronization for
Orchestration-owned maps. ObjectMap, HeaderMap, DeletionQueueMap,
ProtectedObjectsMap, and CleanupCandidateQueue have dedicated map mutexes;
DirectoryChildrenMap is protected by its parent Object lock, and StripeCacheMap
by the backing runtimeFile / Stripe Cache synchronization. A map mutex is never
held while waiting for an Object lock or performing physical I/O. ObjectMap and
queue snapshots copy map structure before Object locks are acquired.

`#OrchestrationAuxiliaryStateLockCatalog` covers mutable non-map state that
needs independent synchronization. InitializationWarnings is protected by
`warningsMu` and is read only through a locked count or detached snapshot.

The public API lock catalog also constrains conditional scopes: non-syncing
Flush takes an Object lock only when dirty cache exists; Release takes one only
for the last handle of a deleted File; empty Write takes none; and Rename locks
strict destination ancestors only when moving a Directory. Cleanup candidate
discovery uses shared Object and runtimeFile locks plus `stripeCacheMu` for
cache-map lookup, while physical cleanup uses exclusive locks.

`#WriteCommitLockScope` specializes this model for a multi-Stripe foreground
write. It requires one exclusive Stripe lock and one exclusive target-Version
lock for every updated Stripe, including Stripe 0, and records that the complete
set remains held through the Stripe 0 commit. The locks are acquired in the
common parent-to-child and ascending-key order, then released in reverse order.

## Per-API lock scope

`api_lock_contracts.json` gives every symbol in `public_api_inventory.json` one
lock record. The catalog is complete by construction: it rejects missing,
unknown, or duplicate API entries. An empty `locks` list means that the API does
not require an Object, Stripe, or Version lock; it does not mean that the API
has no internal mutex, map lock, handle lock, or scheduler synchronization.
Management filesystem entry points identify their Orchestration delegate and
do not acquire a second copy of the resource locks.

Each lock record identifies the resource selector, mode, acquiring layer, and
lifetime. Selectors describe the exact runtime set (for example, only data
Stripes intersecting a Read range, all Dirty Stripes for Sync, or each Version
being cleaned); they are not instructions to lock every descendant.

- Orchestration Object locks protect the selected Object's Header and Namespace
  state. Header-only reads need only the corresponding shared Object lock.
- Orchestration Stripe locks protect individual Runtime Stripe Cache entries.
  Read takes a shared lock on a Cache hit and an exclusive lock only when a
  Cache miss publishes the requested data Stripe. The Object lock protects
  Header reads, so Stripe 0 is not added just to read Header fields. Link also
  updates the backing File Header timestamp and therefore locks its Stripe 0
  Cache exclusively. Release needs an Object lock only when publishing the
  last-handle deletion-queue transition.
  Write takes exclusive locks for Stripe 0 (Header update) and data Stripes
  changed by the in-place write range or resize/rebuild plan. New Objects retain
  only Stripe 0 in the shared Cache after their initial private persistence.
- Flush / Fsync take the exclusive Object lock and exclusive Stripe Cache locks
  for the complete Dirty set, including Stripe 0, through the commit boundary.
  Orchestration does not take Version locks for dirty Cache contents.
- Distribution Stripe locks protect selected Stripe state and serialize
  physical access. Distribution Version locks protect persisted data at one
  `(ObjectID, StripeID, Version)` granularity. `WriteStripeSet` takes both
  exclusively for each requested Stripe / target Version through Stripe 0
  commit; `ReadStripe` takes both shared for ordinary reads and exclusive when
  repair is requested. Autonomous cleanup takes only the exact Version lock.
- `PrepareWriteStart` and Distribution operations that participate in a
  foreground Object transaction declare the caller's Object lock as a
  precondition. Distribution never acquires Orchestration's Object lock itself.

The selectors in this catalog are the normative per-API range. Keep them
minimal: do not add an Object, Stripe, or Version merely because it is an
ancestor, adjacent, or otherwise related to a requested resource.

`write.cue` keeps write-start eligibility separate from commit ordering.
`#WriteCommitOrder` requires every updated data Stripe to be successfully
written and recoverable at `watermark + 1` before Stripe 0 writing can start;
Stripe 0 becoming recoverable at that Version is the commit point.
`#WriteCommitSelectionTransition` defines the post-commit in-memory update:
only data Stripes written by the transaction move to the target Version, while
all other selected Versions remain unchanged. This is not a physical scan or a
recalculation from every Stripe candidate. It is safe because WriteStartEligibility
removes every Version above the old watermark before a write begins, so an
untouched Stripe cannot gain a newly eligible candidate when the watermark
advances by one. Full candidate enumeration and selection reconstruction are
reserved for initialization / recovery. `#WriteCommitLockScope` ensures that
concurrent cleanup or another writer cannot alter any updated Version between
its physical write and that commit.

## Public API contracts and test evidence

`public_api_inventory.json` is the mechanically checked inventory of exported
runtime operations in all `pkg/` packages, including Management, Orchestration, Distribution,
IO, Platform, FUSE, shared types, storage, and benchmark APIs. The Go AST scanner in `spec/cmd/public-api-inventory` includes
exported package functions, exported methods on exported receiver types, and
methods declared by exported interfaces. It excludes exported methods on
unexported implementation types and test-only declarations. `spec/test.sh`
regenerates the inventory and compares it byte-for-byte, so adding, removing,
or renaming an exported operation requires an intentional inventory update.
Exported data types and their fields are not operations and are outside this
operation inventory.

`api_lock_contracts.json` independently assigns an Object / Stripe / Version
lock profile to every inventoried API. This is a complete lock-scope declaration,
not a claim that every API already has a complete behavioral or concurrency test.
The detailed `public_api_contracts.json` audit remains incremental and records
the evidence that has actually been added.

`#PublicAPIOperation` is the detailed contract record for an operation whose
lock, dependency, concurrency, failure, and test obligations have been audited.
It declares lock resource scope, shared/exclusive mode, ownership (`Operation`
or `Caller`), and lifetime. A caller-owned lock is an explicit precondition,
not an implicit guarantee that the callee acquires it. APIs without lock
requirements still need a public contract test. `#PublicAPICatalog` prevents
duplicate detailed-contract IDs and names within a layer.

The detailed test record separates independent evidence: `contract` verifies
observable inputs, outputs, errors, and state changes; `mockedDependencies`
isolates lower-layer calls, call ordering, and injected failures;
`lockProtocol` checks lock acquisition responsibility and hold/release
boundaries; and `callerLockPrecondition` verifies caller-owned locking.
`realConcurrency` must use the real synchronization implementation to prove
exclusion and consistency under overlap. `failureInjection` verifies declared
failure modes. A mocked dependency or lock observer is not evidence of real
mutual exclusion, and a race-detector pass is not a substitute for a targeted
concurrency assertion.

The symbol inventory is exhaustive for the declared runtime package boundary.
The detailed lock/test audit is a separate, incremental task: an operation's
presence in the inventory does not imply that its lock requirements or test
evidence have been audited. The current detailed catalog includes the IO device
probe and monitoring APIs, IO trace/root accessors, Orchestration trace propagation, and the shared
default placement API. Shared interface method behavior is exercised by tests in the packages that
implement those interfaces. The remaining inventoried operations are not
represented as audited or verified by this change. Only audited operations should be added to
the detailed `#PublicAPIOperation` catalog; missing evidence remains visible as
work rather than being represented as verified. The CUE fixtures reject
incomplete evidence for every detailed operation, while Go tests prove runtime
behavior.

## Fsync durability and cache lifecycle

`#FsyncDurability` defines the postcondition of a successful Fsync: after all
Orchestration cache entries are lost, ordinary Read must reconstruct the same
logical file state, using all data required for that reconstruction from
persistent storage. The specification defines the observable guarantee, not
the physical write set or write algorithm.

The cache contracts are operation-specific; Initialize, Read, and Write do
not load the same set of Stripes. The minimal-cache invariant for ordinary
Read / Write operations is that the latest Version of Stripe 0 is always kept
in cache, while only the minimum data-Stripe set required by the operation is
cached. Explicit instructions such as prefetch or maintenance may define a
different cache scope. `#ObjectInitializeCache` requires Initialize to retain
each Object's logical state and Stripe 0. `#ObjectHeaderCache` requires every
Object's own latest Header to remain in its Stripe 0 Cache; a HardLink's
namespace Header Cache is distinct from the shared backing File data Cache.
Header-changing operations first update this Cache and keep the Runtime Header
consistent with it. Deferred changes remain Dirty until commit; immediate
operations publish their staged Cache only after persistence succeeds.
`#ObjectCreateCache` additionally requires a newly created File to
be published with its committed Stripe 0 already retained in its Runtime
Cache, including the Header used by subsequent operations.
`#ObjectReadStripeCache` resolves
the data Stripes required by the Read request. `#ObjectWriteStripeCache`
resolves the target data Stripes and requires edits to be made in their cached
contents without persisting a new Version. A Sync is not required for every
Write; multiple Writes may update the same Dirty Stripe Cache before a
persistence request. `#ObjectCacheWatermarkDirtyState` defines the paired state:
the Object watermark remains the last committed Version while any Stripe is
Dirty, and each Dirty Stripe Cache targets `watermark + 1`. One Sync persists
all Dirty Stripes of the Object, including Stripe 0, at that same target; it
cannot advance the Object-wide watermark while leaving another Stripe Dirty.
Write changes
DirtyState but does not advance the watermark. `#ObjectCacheSync` persists the
accumulated Dirty data Stripes at that target Version while retaining the Object
and required Stripe Cache locks through physical I/O and composes
`#WriteCommitOrder`; only successful Stripe 0 commit advances the watermark
exactly once and clears the persisted DirtyState. A failed Sync preserves both
the prior watermark and DirtyState. The Stripe lock serializes Sync with Writes
to the same Stripe. Synchronous write modes such as O_SYNC / O_DSYNC follow
their own completion requirements.

### Background Writeback and Cleanup

Each operation that marks a Stripe Cache Dirty appends its ObjectID to the
Writeback FIFO. Duplicate ObjectIDs are allowed: the queue is only a list of
work candidates and does not mirror Dirty, Queued, or Running state. The worker
dequeues in FIFO order, acquires the existing Object lock and required Stripe
locks, and rechecks Dirty State under those locks. If the Object is already
Clean (for example, because Fsync persisted it after queue insertion), the
candidate is discarded without a Commit. Otherwise the worker uses the same
Sync / Commit path as Fsync. Existing Object and Stripe locks serialize Worker,
Fsync, and Write operations; no additional per-Object Commit gate is defined.
Fsync never reads from or mutates the Writeback queue. A failed Commit leaves the Watermark and Dirty State unchanged. Management records the worker failure and moves that worker to the tail of the dispatch order; other eligible workers are considered before retry. Abnormal fallback is a separate policy and is not implied by this retry rule.

Writeback and Cleanup have independent queues and worker state. They are not
chained into one operation, and neither worker retains locks while the other
performs its work. Management owns the shared Background dispatcher and
reevaluates worker priority from the latest metrics before every safe unit. The
initial priority is Writeback before Cleanup; metric inputs and thresholds are
not fixed here. The dispatcher admits one safe unit at a time. Before each safe unit it checks for active or waiting Foreground work. If
Foreground work exists, it retries the check after one second; otherwise it
starts immediately. It continues between safe units without a delay while no
Foreground request is active or waiting. If all queues report no work, idle queues are rechecked once per
second. Exclusive / Stop drains the active Background unit.

`#ObjectStripeRead` is the normal read-through rule: use a Stripe's cache
entry when present, otherwise read it from persistent storage, and retain the
resolved Stripe in cache. In CacheLimited, Read follows the same per-Stripe
cache lookup path. A cache hit is returned normally; when a Stripe misses, the
subsequent Distribution read is rejected before persistent I/O or cache fill.
No whole-range preflight is performed. `#CacheLimitObservation` enters
CacheLimited immediately when either safety threshold is reached (OR). Recovery
uses independent hysteresis widths and requires both recovery thresholds (AND):
cache usage at or below the cache limit minus its width, and available host RAM
at or above its minimum plus its width. The stop-side decision never waits for
a recovery timer or hysteresis. `#DefaultCacheSafetyPolicy` targets a
GitHub-hosted Linux runner with 16 GiB RAM: 2 GiB cache limit with 256 MiB
hysteresis, and 2 GiB available-RAM minimum with 1 GiB hysteresis. All four
values are independently configurable. The current Scheduler implementation
performs the observation from its existing periodic poll branch; the poll
interval is an implementation detail, not a CacheSafety contract, and need not
remain coupled to Background worker cadence. An unavailable safety observation fails closed and does not reopen cache growth. `#CacheGrowthAdmission` disallows cache
growth while CacheLimited. Every operation-specific contract validates
selected Versions against the Distribution selection derived from the Stripe
0 watermark. `#CacheEvictionEligibility` and `#CacheMemoryBound` separately
define when entries may be evicted and the implementation-independent memory
bound.

The Writeback fixtures cover duplicate FIFO candidates, head-of-queue selection,
Dirty and Clean dequeue paths, Fsync bypassing the queue, successful and failed
Stripe 0 publication, independent workers, and the initial Management priority.

The cache fixtures exercise the contract boundaries independently:

- Initialize: persistent-load and cache-hit paths, Stripe 0 watermark matching,
  and rejection of eager data-Stripe loading.
- Read: one- and multi-Stripe requests, cache-hit and persistent-load paths,
  exact requested-set coverage, duplicate / out-of-layout IDs, and
  selected-Version matching. A missing unrequested Stripe is valid; a missing
  requested Stripe is not.
- Write: cache-hit and persistent-load paths, exact target-set coverage,
  duplicate / out-of-layout targets, selected-Version matching, and no new-Version
  persistence before Sync.
- Sync: new-Version assignment, edited-cache prerequisite, successful and
  recoverable data writes, unique data Stripe IDs, and Stripe 0 commit ordering.


## Placement and capacity model

`placement.cue` separates the Object-wide placement policy from the physical
Drive assignment of each Stripe and the capacity reservation for a Version.
`#DrivePlacementCapacity` combines the `#DrivePlacementProjection` exposed by
`#DriveControlState` with the reserved and allocatable totals read from the
owning I/O instance. The I/O instance derives allocatable capacity from its
latest physical AvailableBytes and its own outstanding physical-file reservations. An Unavailable Drive contributes
zero placement capacity; a Drive with zero allocatable bytes cannot satisfy a
positive allocation. A concrete Stripe placement must name only Available
Drives and must fit each Drive's unreserved capacity. Capacity is checked
against the physical bytes required by the placement, not merely against
whether a Drive has nonzero free space or its relative size ranking.

`#ObjectPlacementPolicy` defines the Object-wide layout and redundancy policy.
`#ObjectPlacementPlan` defines its contiguous logical Stripe layout, including
mandatory Stripe 0, the variable first data-Stripe ChunkSize, and the fixed
maximum ChunkSize for StripeID 2 onward; it does not select physical Drives.
`#GeometryBackedObjectPlacementPlan` requires this logical plan to match the
calculated geometry's N, mode, Stripe count, and Chunk sizes.
`#GeometryBackedVersionPlacementPlan` then requires Version-specific physical
placements to cover exactly that logical Stripe set. `#VersionPlacementPlan` maps each Stripe to its physical Drive set and allows a
new Version to use a placement distinct from earlier Versions. The aggregate
per-Drive requirement must equal the sum of that Version's per-Stripe Chunk
payload requirements. It is used to choose feasible Drive assignments; it is
not the reservation ledger. Each physical file reserves its physical Chunk
allocation size, including a full 4 KiB allocation unit for a short mirror
payload. Raw file bytes contain no per-file length prefix. `#CommittedVersionPlacementImmutable` prevents
changing the Object layout or Stripe-to-Drive assignments of an already
committed Version while allowing a new Version number to use a different
Drive set. The capacity values embedded in a placement plan are the evidence
snapshot used when that plan was evaluated, not a live Drive status feed.

`#PlacementResizeTransition` models the old and newly derived geometry for a
file-size change. Its `changes` map covers the union of the old and new Stripe
IDs. Each `#PlacementResizeStripeChange` is `Retain` only when the logical
range and physical geometry are unchanged; otherwise an existing Stripe is
`Rewrite`, a new Stripe is `Create`, and a Stripe no longer in the logical plan
is `Remove`. The replacement Version must be committed before obsolete
physical data is released. Runtime resize paths
recompute the plan for size-changing Write / SetAttr / Truncate operations and
rebuild only the ranges that require it; same-size overwrites do not replan.

`#IOPhysicalFileReservationLedger` models the single reservation Map owned by
one I/O instance. Each entry represents one physical file, `reservedBytes` is
derived from the Map, and `allocatableBytes` is recomputed from the latest
physical AvailableBytes minus the reserved total. The I/O capacity mutex
protects the Map and derived values; a separate refresh mutex serializes
filesystem observations and Write completion. The lock order is refresh then
capacity, and the capacity mutex is never held while waiting for a refresh.
Management does not keep a second reservation ledger.
`#PlacementReservationAdmission` validates a batch of physical-file
reservations against one I/O ledger. Duplicate IDs, unavailable capacity, or
insufficient capacity reject the entire batch without mutation.
`#PhysicalChunkReservationSize` requires at least one full Chunk allocation
unit even when a Mirror payload is shorter. `#PhysicalFileReservationRelease`
validates one-ID release and idempotent no-op behavior without changing
unrelated file reservations.
After admission, a reservation is released or consumed one physical file at a
time. A physical Write refreshes the actual filesystem capacity and removes
that file's reservation in the same ledger critical section; Delete refreshes
the actual capacity and recomputes allocatable bytes. Orchestration plans all
physical files for a Version before writing, groups reservations by owning I/O,
and Management forwards each batch to its I/O owner. If a later I/O rejects
its batch, previously accepted per-file reservations are rolled back. Read
repair also reserves each target physical file before attempting its write. No
Management-owned reservation map or plan-level completion state is retained.

The previous committed Version remains retained while a new Version is planned,
reserved, or written. It may be released only after the new Version commits.
Existing committed Version placement is immutable: changing its physical Drive
assignment is a separate relocation lifecycle, not an in-place plan mutation.

Planning-time insufficient capacity and execution-time write failure are
different outcomes. A plan that does not fit must be rejected before writing.
A later I/O failure may still abort a capacity-valid plan because availability
can change or the storage path can fail after planning; it must not be reported
as a planning-capacity rejection. Drive ranking / balancing is a policy choice
among feasible candidates and cannot replace the capacity feasibility check.

## Cleanup and recovery state model

`cleanup_recovery.cue` models the state classification and the facts needed at
the execution decision point. It does not model worker loops, queue scheduling,
lock acquisition procedures, or physical I/O operations.

- `#StripeCleanupClassification` consumes the physical Version inventory and
  the cached Stripe 0 Watermark / latest Header observed by Orchestration while
  holding the Object lock. For a logical Stripe, Orchestration selects the
  greatest recoverable Version at or below the Watermark: that Version is
  `ActiveVersion`, lower Versions are `OldVersion`, and higher Versions are
  `AbnormalVersion`. Stripe 0 selects the Watermark itself. For physical
  Stripes outside the latest Header range, Versions below the Watermark are
  `OldVersion` and Versions at or above it are `AbnormalVersion`.
- `#VersionCleanupEligibility` combines that classification with Object-lock
  ownership, Watermark stability, whether the target is recoverable, whether a
  newer recoverable Version exists, and the relevant Drive permission snapshot.
  An Old Version requires `deleteAllowed`; an Abnormal Version requires
  `preserveAllowed`. Deleted Objects use the separate
  `deleteLogicalObjectsAllowed` permission. Version-lock acquisition is a
  separate physical-execution prerequisite (`executable`), not part of logical
  eligibility. An Abnormal Version that is still recoverable and has no newer
  recoverable successor is classified but is not yet eligible.
- `#DriveCleanupPermission` records the effective per-Drive permissions separately for old-Version deletion, abnormal-data preservation, and logical-Object deletion. `#DriveControlState` derives these permissions from the current operational state and the corresponding Management policy flags.
- `#CleanupCandidateIdentity` records the Orchestration-owned queue identity
  `IOIndex + ObjectID + StripeID + Version + Method`; it intentionally does not
  snapshot the physical file list.
- `#DeletedObjectCleanupEligibility` requires a readable Deleted Header, no
  open handles, and `DeleteLogicalObjectsAllowed` on every Drive containing the selected Version's
  physical data. A Deleted Header takes precedence over per-Object Namespace
  validation; Namespace-protected undeleted Objects are not reclaimed. Drive
  permissions are evaluated against only the selected Version's drives. Logical Object
  deletion is split into one `(StripeID, StripeVersion)` per unit; the Object
  remains queued until all versions are removed. Orchestration does not acquire Object / Stripe Cache locks for deleted-Object
  physical I/O; Distribution holds only the selected Version lock.
- `#StripeRecoveryState` describes a read observation containing only Chunks
  that were successfully read and validated. It distinguishes Healthy,
  Degraded, ReconstructionRequired, and Unrecoverable states, and whether repair
  is available from the caller-supplied placement. Repair updates the same
  Version; it is not a new commit.
- `#CleanupMethod` fixes the two physical cleanup methods: deleting old Versions
  and preserving abnormal data by moving it into the preservation area.

The Version cleanup decision is deliberately narrower than classification.
Orchestration must hold the Object exclusive lock and keep the cached Watermark
and latest Header stable. The Stripe must be invalid for that Version: the
Version itself is unrecoverable, a newer recoverable Version exists in the same
Stripe, or an OldVersion belongs to a physical Stripe outside the logical Header
range. The method-specific Drive permission is also required. Only after
logical eligibility is established does Distribution acquire the target
Version exclusive lock for physical access. The CUE input `versionLockAcquired`
is an observation of that separate execution prerequisite.

## Write-start state model

Write-start handling is independent of the Orchestration Cleanup decision. At the
point an Object lock has been acquired, every recognized physical Version in
all Stripes above the Stripe 0 watermark is an abandoned/corrupt Version for that Write, whether
or not its Chunk structure is valid or it is recoverable. `#WriteStartEligibility`
checks that the Object lock is held and that no such Version remains in the
ordinary physical scan set. The observation records structural validity and
recoverability for traceability, but neither attribute changes the abandoned
classification. The physical Version observation includes all
recognized filename-derived Versions, including Versions containing invalid
Chunks; it is not limited to the recoverable candidates used by
`#LatestVersionSelection`. Write removes or preserves those Versions itself and
does not consult Cleanup classification, candidate queues, or Cleanup Drive
permissions. The two responsibilities may inspect the same physical state, but
neither calls or controls the other. The lock-scope relationship between these operations is checked by `#ConcurrentMutationSafety` in `concurrency.cue`.

The Object lock is acquired before the persistence transaction observes the
watermark and remains held through the Stripe 0 commit decision. The target is
always the last committed watermark plus one. A successful Stripe 0 commit
advances the watermark exactly once; a failed or interrupted pre-commit
transaction leaves the previous watermark authoritative. Once the lock is
released, a later persistence transaction takes a new watermark observation
and treats any still-present higher Version as corrupt. This is a transaction
ownership rule, not a CUE procedure or lock protocol.

Physical enumeration, malformed physical files, and read error detection
remain runtime responsibilities. Initialization groups recognized Chunk files
into their Object / Stripe / Version state. This first state model begins after
physical observations have been grouped into Version data. It does not detect
silent corruption when bytes are successfully read, and it does not compare data
contents with parity contents.

## Mapping specifications to Go

Use Go doc comments on the function that owns or enforces a responsibility.
Add one bracketed CUE identifier tag for each constraint the function owns:

    // planPlacement determines a permitted layout for new data.
    // [NewPlacementCandidate]
    func planPlacement(size uint64, overrides ...cfg.Placement) ([]stripePlacement, error) {
        // implementation
    }

The tag value is the CUE definition name without the leading `#`. Tags are
project conventions, not Go language directives. A function may have multiple
bracketed tags, and one specification may be implemented by multiple functions.
Do not add tags merely because a function happens to call another tagged
function; tag the function that owns the guarantee.

Use the same tag in a test function's comment to identify the specification
whose behavior the test verifies:

    // TestPlanPlacementMirrorBoundary checks the small-file placement constraint.
    // [NewPlacementCandidate]
    func TestPlanPlacementMirrorBoundary(t *testing.T) {
        // test body
    }

For CUE fixture cases, use the corresponding CUE definition in the harness in
`test.sh`; give each case a name that describes the condition being exercised.

## Relationship and coverage model

The intended mapping is many-to-many:

- one specification may require several Go functions;
- one Go function may enforce several specifications;
- one specification may be verified by several tests;
- one test may exercise several specifications.

The tags are traceability metadata, not proof of correctness. CUE fixture tests
check that the constraints accept and reject the intended data. Go tests check
runtime behavior. CI tooling may later parse these tags and CUE definitions to
report missing implementation links, missing tests, stale identifiers, and to
generate specification-to-function-to-test diagrams. Until such tooling exists,
reviewers must check that each guarantee has meaningful behavioral tests; tag
presence alone must not be treated as coverage.

## Layout specification boundary

`#NewPlacementCandidate` checks whether a proposed new layout is permitted by
the data length and placement configuration. StripeID 1 may use a variable
ChunkSize when it is the only data Stripe. If StripeID 2 is present, the first
data Stripe and every subsequent data Stripe must use the format maximum.

`#RecoveredObjectLayout` checks persisted evidence independently of current
external configuration. The physical redundancy layout is reconstructed from
the `LayoutID` encoded in chunk filenames. The Header's layout metadata must
agree with the Stripe 0 filename-derived layout, and every selected recoverable
stripe in the logical file must use that same physical layout. Stripe 0 uses
the format-defined Chunk size; StripeID 1 uses the ChunkSize stored in the
Header; StripeID 2 onward use the format-defined 2 MiB maximum. When StripeID 2
exists, Header.chunkSize must also equal that maximum. Physical stripes beyond
the logical EOF are not part of this evidence.

The caller must supply the complete set of selected stripes in the logical
file. Selecting recoverable Versions and ensuring that the physical scan is
complete remain Go/Distribution responsibilities. CUE checks consistency of
the supplied evidence; it does not scan physical files itself.

This separation is intentional: changing the configured disk count or
placement policy must not, by itself, make previously written data
unrecoverable. The specification validates recoverability and consistency of
persisted data rather than requiring old data to match today's settings.


## Drive runtime and control state

`#DriveRuntimeObservation` keeps the smallest independently collected facts
separate: physical-device status and identity availability, filesystem-capacity query
availability and values, model, media type, spindle presence, SMART health,
temperature, spin state, power state, probe capabilities, and the three
independent Cleanup policy permissions. `#DriveObservationState`
distinguishes unknown, supported, unsupported, and unavailable observations;
missing telemetry is not interpreted as a healthy or failed device.

`#DriveControlState` derives `operationalState` as Available only when physical-
device status, resolved identity, and filesystem-capacity observations are all
available. The placement capacity projection is the observed `AvailableBytes`
only in that state, and zero otherwise. Each Cleanup action permission is
derived from that state and additionally requires its corresponding Management
policy flag. This is an admission precondition, not a guarantee that an
individual I/O operation will succeed. `smartHealthAssessment` reports SMART
health as advisory information. SMART failure, unsupported telemetry, and a
standby power state do not by themselves disable I/O. Capacity is retained as
an observation, but no generic free-space threshold is invented: the actual
operation must still handle insufficient space and I/O errors. The derived
Cleanup permission shape is consumed by `cleanup_recovery.cue`, keeping the
policy-to-control mapping consistent with the execution eligibility rules.


## Lifecycle failure observation

`lifecycle.cue` defines `#MapIntegrityCounter` per Map kind and entry identity.
The counter tracks consecutive failed integrity checks for that exact entry;
a successful integrity check for the same entry resets it to zero. Successes
for other entries and ordinary operation success do not reset it. The positive
failure threshold is policy input and its numeric value is intentionally not
fixed here. `#MapIntegrityFailure` evaluates one counter, while
`#SystemFailureCondition` combines all counters with the number of Drives
currently observed as available for both reading and writing. Zero available
Drives or any counter at its threshold makes the system Failed. One available
Drive is sufficient to avoid the Drive-count failure condition; degraded
redundancy alone is not a Failed condition. Intermittent anomalies below the
threshold remain metrics rather than Lifecycle triggers.

Lifecycle transitions use one Maintenance request from Ready, CacheLimited, or
Failed. Ready and CacheLimited enter Draining and wait for admitted work to
finish; Failed enters the same Draining phase but completes it immediately
because work is already stopped. Both then enter Maintenance. Returning to
service always follows Maintenance → Initializing → Ready; Ready is reached
only after initialization completes. An initialization failure enters Failed
when a system-wide Failed condition holds, otherwise it returns to Maintenance
as a recoverable failure.

CacheLimited is a runtime safety state separate from Ready. It is entered when
either Runtime Object Cache usage reaches the configured FlexRAID cache limit
or available host RAM reaches its configured minimum. It returns to Ready only when cache usage is at or below the cache limit
minus its configured hysteresis width and available RAM is at or above its
minimum plus its independently configured hysteresis width. Entry is immediate; only
recovery uses hysteresis. Defaults target a 16 GiB GitHub-hosted Linux runner:
2 GiB cache limit / 256 MiB cache hysteresis and 2 GiB available-RAM minimum /
1 GiB RAM hysteresis.
Cache growth is denied in CacheLimited. Read continues through the normal
per-Stripe cache lookup path: cache hits are returned, while a cache miss is
rejected at the Distribution read boundary before persistent I/O or cache fill.
No whole-range preflight is required. All other POSIX filesystem operations retain
Ready admission; an operation that would add a cache entry or increase retained cache
payload is rejected at the cache mutation boundary. Existing cache entries remain usable
and mutable where the operation does not increase retained cache payload. Background Writeback and Cleanup continue so
dirty cache can be persisted and obsolete entries can be released. Bookkeeping and
lifecycle Status remain available.

Lifecycle operations are classified by `OperationNature`, based on their effect and
safety boundary rather than CLI namespace. `#OperationCatalog` maps each concrete
operation to one nature, and `#OperationProfiles` defines exactly one profile per
nature. An operation definition declares only its nature; its execution profile is
derived from that nature rather than repeated at each operation.

The profile defines two parallel execution properties: `condition` (the Lifecycle
phases in which the operation may run) and `mode` (`Background` or `Foreground`).
Foreground additionally defines its response as `Synchronous` or `Task`; a short
OneShot and a long-running Task are both Foreground, not separate execution modes.
Background work has no request-scoped response or Task.

`admissionMatrix` is generated as the Phase × OperationNature projection of the
same `condition` values. It is not an independently maintained policy, so the
execution condition and admission rule cannot drift apart. `#AdmissionRule`
fixtures are checked against this generated matrix by `spec/test.sh`.

The catalog currently classifies ordinary FUSE operations as Foreground /
Synchronous in Ready; Bookkeeping and Observation as Foreground / Synchronous
after initialization; lifecycle-only Status and Stop as Foreground / Synchronous
in every phase; Audit as Foreground / Synchronous in Ready, Maintenance, and
Failed; and other Lifecycle controls according to their transition-specific
conditions. Cleanup policy mutation and TaskControl are Foreground / Synchronous
after initialization. During Initializing, Status and Stop are the only admitted
operation natures; FUSE is mounted only after Ready.
Recovery and Scrub are Foreground / Task and currently Maintenance-only; their progress queries
use Observation and their cancellation requests use TaskControl. Recovery here
means an explicit full workflow, not Distribution's on-demand Stripe reconstruction
or same-Version repair during an ordinary Read. Scrub remains conservatively
Maintenance-only until its scan / repair and I/O coexistence contract is defined.
Their callers must explicitly request Maintenance first; these operations do not
implicitly perform the Draining → Maintenance transition and do not automatically
Reinitialize when they complete.

Orchestration Writeback, Orchestration Cleanup, and Management-owned background work are Background
operations that run while the Worker is Ready. Writeback and Cleanup use independent queues and worker state; Management selects the next safe unit by priority. Orchestration owns the Cleanup candidate queue and Watermark-based
classification, drive-permission checks, and logical eligibility decisions for
both physical Version cleanup and logical Object deletion. It holds the target Object lock from the cached Stripe 0
Watermark read through completion of the delegated physical operation. Distribution
does not run an autonomous Cleanup worker or classify candidates; it executes the
explicit Object / Stripe / Version / Method selected by Orchestration under its
internal Version lock. `CleanupExecution` represents the synchronous request to
the Management Background dispatcher while Ready. The dispatcher selects one Cleanup safe unit at a time. It is not admitted in Maintenance
because Ready-dependent workers have stopped, and it does not create a second
Management Task or bypass worker ownership. Cleanup progress is observed from the
Management dispatcher's Cleanup worker status.

### Foreground / Background / Exclusive admission

`#ExecutionSchedulerState`, `#ExecutionAdmission`, `#ExclusiveAdmission`, and
`#ExecutionSchedulerContract` define the shared Management Scheduler gate. The
Scheduler counts active and waiting Foreground requests and admits at most one
Background safe unit. A Background unit can start only when there is no active
or waiting Foreground request and no Exclusive / Stop admission closure. A unit
already in progress is not preempted. Foreground requests start immediately
while that unit runs; data conflicts are resolved by lower-layer locks. Active
or waiting Foreground work prevents the next Background unit from starting.

The Foreground admission unit is one complete FUSE callback. A callback that
calls one Management API is admitted at that API entry; a callback that calls
multiple Management APIs uses `Management.RunForeground` once and propagates its
Context to nested calls. Nested APIs reuse that admission instead of incrementing
the Foreground count again. The Orchestration Object lock group remains separate
and is acquired independently by each Orchestration API.

Exclusive and Stop requests close new Foreground and Background admission before
being queued. Foreground requests whose admission was registered before closure are still
accepted even if their queue publication races behind the Exclusive request;
they drain before the next Exclusive safe unit while Lifecycle is Draining or
Maintenance. A transition to Failed does not revive those operations. Exclusive
starts only after active and waiting Foreground work and the active Background
unit have drained. Bookkeeping operations remain
admissible while normal admission is closed so existing handles can be released;
they run between Exclusive safe units. Handle-release Bookkeeping preserves
request context values but ignores request cancellation after admission, so a
cancelled FUSE request cannot abandon handle teardown. The FUSE close-triggered
Flush also detaches request cancellation after Foreground admission because its
error is returned by `close(2)` and Release cannot report a persistence failure.
Stop closes admission
permanently.
After an Exclusive queue drains and Lifecycle returns to Ready, normal admission
reopens.

Orchestration Cleanup uses one physical Version candidate or exactly one `(StripeID, StripeVersion)` of a logically deleted Object as its safe unit. A deleted Object remains queued between Version units. Management MaintenanceExecutor
uses the Provider's minimum safe unit. Both release and reacquire the same
Background permit between units. Continuous Foreground demand may starve
Background work by design; Background work must not delay a waiting Foreground
request beyond the unit already in progress.

The Scheduler fixtures exercise idle admission, active and waiting Foreground,
active Background, Exclusive closure, Bookkeeping exceptions, drain readiness,
and invalid overlapping states. These fixtures are executed by `spec/test.sh`.

The current CLI command tree names `system`, `drive`, `cleanup`, and `config`.
MaintenanceRequest, Reinitialize, and Recovery / Scrub task operations are
represented in the operation catalog, but their CLI subcommand names, arguments,
and RPC method names have not yet been assigned. Controller-only commands
(`frcon serve`, `system start/stop`, and `config`) and Worker process start remain
outside the Worker Lifecycle admission matrix.

The Map counter identities cover the authoritative runtime maps used for
cross-reference and lookup in Orchestration and Distribution. Temporary
algorithm maps and metrics aggregation maps are excluded. The counter state is
runtime observation, not persistent filesystem data.

## Metrics state model

`metrics.cue` defines the state-derived Orchestration metrics contract in three
stages. `#MetricsInitialState` requires one complete source snapshot and an
applied revision equal to the source revision; its aggregate is the sum of all
unique source contributions. `#MetricsMutationCoverage` fixes the mutation
catalog and, for each mutation kind, the detection point, update owner, and
exact metric fields that may change. `#MetricsDeltaApplication` requires a
complete batch for an advancing revision, unique event and source identities,
one effective application per event, and replacement arithmetic from each
source's old contribution to its new contribution. Fields outside the declared
mutation impact must remain unchanged.

The mutation catalog covers Object/header-index lifecycle, Directory entries,
Symlink target bytes, Stripe Cache entries and bytes, zero ranges, cache locks,
Deletion and Writeback queues, Cleanup candidate counts / file bytes / reclaimable bytes, protected Objects,
initialization warnings, and logical missing-file classification derived from
Distribution state. The fixtures include valid initial/delta states and
rejections for incomplete snapshots, aggregate mismatches, missing mutation
coverage, unrelated-field changes, duplicate events, and repeated application.

This contract covers state-derived inventory and memory metrics, including logical missing-file counts; operation counters and bounded recent-event histories remain event counters rather than reconstructed inventory. CUE validates the declared state model and arithmetic; it cannot discover an
unlisted Go mutation path or prove that runtime updates are synchronized and
atomic. Go tests must exercise each mutation path and verify that the runtime
snapshot matches the same contribution model. The fixtures are contract
examples, not runtime measurements.

The Go runtime builds the retained snapshot during Orchestration startup.
`GetMetrics` only copies the retained snapshot; it does not query Distribution,
walk Namespace objects, inspect file caches, rebuild Cleanup candidates, or
acquire the global Object lock group. Namespace and queue counters are updated
at their mutation owners, while per-File cache contributions are replaced from
the current cache state after relevant Read / Write / Flush / Writeback / cache
eviction paths. Distribution missing-file classifications are refreshed after synchronous
Write/Fsync/Flush/Writeback/Truncate/SetAttr commits, Cleanup mutations, and
Unlink reachability changes; detailed Cleanup candidate metrics are refreshed
when the candidate queue is rebuilt.

`metrics_lifecycle.cue` separates the authoritative Control state from diagnostic
Metrics state. Control publishes an identified, revisioned event before releasing
its state lock, but does not wait for Metrics aggregation or its aggregation lock.
Metrics owns the event queue, aggregation state, and immutable published snapshot;
the aggregator never acquires Control locks. Management reads only the terminal
Health Snapshot, read-only and without waiting for Metrics locks or aggregation.
Health states (Healthy / Degraded / Critical / Unknown) are observations, not
Lifecycle phases and cannot directly mutate Lifecycle.

During normal operation, Metrics aggregation is asynchronous. Once Management
has drained ordinary work and entered Maintenance, it may request synchronous
diagnosis against authoritative Control state and rebuild the Metrics snapshot.
Diagnosis does not itself define or grant permission to recover; recovery
conditions remain a separate contract. The existing Lifecycle transition into
Maintenance remains Draining → Maintenance after active work has drained.

These are CUE architecture contracts; they do not claim that the Go runtime has
already been migrated to the independent Metrics layer or that event publication
is currently non-blocking. The implementation and runtime tests must establish
those properties separately.

`spec/check-metrics-links.sh` checks that every CUE mutation ID has both a Go
implementation annotation and a Go test annotation, and rejects unknown IDs.
This is a comment-based traceability check: it does not yet use Go AST analysis
to detect unannotated state writes, and the linked Go tests remain responsible
for proving runtime behavior.

`#OrchestrationAuxiliaryStateLockCatalog` defines synchronization for mutable
non-map state. Initialization warnings use a dedicated RWMutex and are exposed
through detached snapshots or a locked count.


### Sparse logical-zero Stripe flags

`#ZeroStripeFlagLayout` defines the inline 512-byte bitmap (Stripe IDs 1–4096)
and the variable-length extension for Stripe IDs 4097 and above. The extension
length is derived from the maximum logical Stripe ID and rounded up to bytes;
when all extended bits are zero, the flag file is omitted. `#ZeroStripeFlagVersion`
requires a present flag file to match the Header Version exactly and forbids
fallback to an older flag-file Version. `#ZeroStripeFlagCommit` keeps Header /
Stripe 0 as the commit point after the flag file is persisted. `#ZeroStripeFlagLock`
requires both metadata locks to be acquired as one lock group. The read and write
contracts specify zero synthesis without a data-Stripe cache entry and
zero-initialized partial writes. `#ZeroStripeFlagTruncate` distinguishes newly
introduced full zero Stripes from an existing partial tail Stripe, whose old
prefix must be preserved when a truncate extends within that same Stripe.

The Go implementation stores the extension as an additional Stripe in the
same Distribution Object, using the reserved StripeID `MaxInt64`. The metadata
Stripe uses the same layout and chunk geometry as the Object's regular data
Stripes, and is persisted in the same `WriteStripeSet` Version as Stripe 0.
Stripe 0 remains the sole commit point. Startup uses an exact-Version metadata
lookup; if the extension is absent from the committed Version, all extended
flags are interpreted as zero and no older extension Version is selected.

The current implementation supports one extension Stripe. If the encoded flag
payload exceeds that Stripe's logical capacity, persistence returns an explicit
error rather than truncating the bitmap. Supporting multiple extension Stripes
would require a separate contract change.
