# Hot tier: mirrored shards on hot nodes

**Status:** implemented. `docs/Design.md`, "Hot and warm tiers", describes it as built; where they differ, Design.md
is current. Left to the builder and settled there: the serve-first-off wait sits in an `IndexEventListener`'s
`beforeIndexShardRecovery` (`AspenServeFirstWait`), before the recovery contacts its source, not before the engine
opens (there it outlasted the source's prepare-translog request); leftover mirrors move to a trash folder under the
node's data path, deleted in the background; taking `write.lock` on a mirror shows the newest commit.

## Intent

OpenSearch runs data in tiers. In its classic hot-warm architecture, nodes carry an attribute
(`node.attr.temp: hot` or `warm`, any name the operator picks), and an index moves between tiers by allocation
filtering (`index.routing.allocation.require.temp: warm`), usually driven by Index State Management's `allocation`
action as the index ages. Hot nodes serve from local disk; warm nodes trade latency for capacity.

Aspen shards today serve every copy in lucene-aspen's remote mode: reads go through the node's block cache (off-heap,
with an optional disk tier) and miss to Aspen. That is the counterpart of OpenSearch's warm tier. This work adds the
hot tier, so that the same lifecycle works on Aspen indices: a shard on a hot node keeps a full local copy of its
index, read through `MMapDirectory` (lucene-aspen's mirror mode), while Aspen stays the only source of truth.

Why: completeness, so that an operator's hot/warm lifecycle carries over to Aspen indices. There is no measured
latency problem behind it.

## Goals

- A node is hot or warm by a node setting. On a hot node every Aspen shard copy (primary or replica) is mirrored
  locally; on a warm node it is served in remote mode, as today.
- Moving an index between tiers is OpenSearch's own allocation (filters, awareness, ISM's `allocation` action): a
  relocation, which stays the copy-free hand-off already built. No new API.
- **Serve first (the user's design preference).** A shard copy on a hot node serves reads and writes as soon as it
  opens, reading remotely what is not yet local, while its local copy downloads in the background. Nothing waits for
  a download to finish: not the directory's open, not the shard's recovery, not a relocation hand-off, not a
  replica's refresh. A node setting turns this off, for operators who prefer a hot copy to be fully local before it
  serves.
- Reads move to the local copy as files become local, including for readers already open, without reopening them.
- The local copy is a cache: crash-only, never needed to recover, removed when the shard leaves the node or its index
  is deleted, reused when the shard comes back to the node.
- Local disk use of mirrored shards is visible to OpenSearch's disk-based allocation, and mirroring stops before a
  node reaches the high disk watermark (best effort, see "Disk").

## Non-goals

- OpenSearch's tiering API (`POST /<index>/_tier/_warm`, `index.tiering.state`, `index.store.data_locality`), which
  is built around remote-backed storage. Possible later as its own item (`Todo.txt`).
- A tier per index on one node (one node serving some indices mirrored and others remote). The tier is the node's.
- A size-limited ("hybrid") mirror. Warm nodes with a disk tier serve that need.
- Mirror mode for anything but Aspen shards; nothing changes for other indices.

## Anti-goals

- A hot copy that blocks the cluster applier thread, a recovery or a relocation hand-off on a download (unless the
  operator turns serve-first off, and even then never the applier thread).
- Any local file a shard needs to recover. Losing the mirror folder, or the whole node, loses nothing.
- Full-shard downloads that fill a node's disk until OpenSearch blocks writes (flood stage).
- OpenSearch-specific code or wording in lucene-aspen.

## Constraints

- CLAUDE.md applies. lucene-aspen changes are general library features, made there under its own `CLAUDE.md` (its
  tests, its `docs/Design.md`), published locally, then used here. OpenSearch changes go on the fork's
  `lucene-on-aspen` branch as general extension points, proposable upstream, behaving as before for indices that do
  not use them. `docs/Design.md` here is updated in the same change.
- Crash-only. Nothing depends on close.
- `newDirectory` runs on the cluster applier thread, bounded to 10 s (`AspenDirectoryFactory.OpenTimeout`).
- lucene-aspen's mirror rules: one mirror directory per (path, index) per JVM (`MirrorInUse`); Linux is the supported
  OS for mirror mode.
- Test clusters run several nodes in one JVM, each with its own data path.

## Approaches

Considered in the conversation:

- **A. Hot and warm as node roles, through allocation (chosen).** A node setting picks the tier; an index changes
  tier by relocation, which is already copy-free and already tested. Matches the classic hot-warm architecture and
  ISM's `allocation` action. Costs: the tier belongs to the node, not the index.
- **B. Support OpenSearch's tiering API.** The fork's tiering service accepts `SHARED_STORE` indices and maps
  `index.store.data_locality` to mirror or remote mode. Much more fork work, as that service assumes remote-backed
  storage throughout (its validators, warm-role nodes, the file cache), for a newer, less used API.
- **C. A, then B later.** The mirror work carries over.

The user chose A.

Within A, for serve-first, two ways to move already-open readers onto local files were weighed (my call, below): inputs
that switch from remote to local in lucene-aspen, against engines reopening their readers from scratch once the copy is
local. Switching inputs was chosen: the primary's readers come from its `IndexWriter`'s pooled segment readers, which
cannot be reopened from scratch without dropping them, and a large old segment that is never merged would otherwise
be read remotely for as long as it lives.

## Design

### lucene-aspen: serve-first mirror mode

General features of mirror mode, each behind a `MirrorOptions` field whose default keeps today's behaviour, so other
users of the library see no change. Field names are the builder's; the behaviour is decided here.

1. **Open without waiting.** An option makes `AspenDirectory.open` in mirror mode return once the lease is in place,
   showing the newest commit at once, whether or not it is local: names of the shown commit that are not local are
   read remotely (`AspenIndexInput`, through the block cache and its disk tier), and the commit downloads in the
   background as a download target does today. Today's `open` blocks until the newest commit is local.
2. **Show first on refresh.** With a second option (separate from 1, as serve-first off opens without waiting yet
   shows only local commits), `listAll`'s refresh shows a newer commit at once rather than once
   it is local, and starts its download. `AspenNrtReaderManager` in mirror mode likewise shows a winning checkpoint at
   once, rather than once its files are local (it already downloads them with the mirror's `Downloader`). Today both
   show a commit or checkpoint only once it is fully local.
3. **Inputs that switch to the local copy.** A mirror input opened remotely for a file that is still downloading
   switches to the local file once its download completes, for the master input and every clone and slice, at each
   one's own position, without the caller doing anything. Reads during the switch return correct bytes (the file is
   immutable, so both sources agree). The local open after the switch uses the input's `IOContext`. An input opened
   remotely stays a plain `IndexInput` after the switch (it does not become a `MemorySegmentAccessInput`, as Lucene
   decides on those paths when the input is opened); inputs opened after the file is local are today's local inputs.
   A switched input counts as an open local input for the sweep's rules (a local file is not removed while an input
   has it open). A failed switch (local open fails) leaves the input remote and is logged, as a failed local open is
   today. Without option 1, inputs still switch: a writer's or NRT reader's remote input of a downloading file
   benefits too.
4. **A free-space floor.** An option (bytes) stops the mirror from starting a download, or a write-through's local
   copy, while the free space of the mirror's file system is below it; reads of those files stay remote. Downloads
   resume, by the existing back-off, once space is free again. Logged when it starts holding back, not at every
   `listAll`. The floor is read each time (a supplier, not a constant), so a user can tie it to a changing setting.
   Best effort, not a hard guarantee: the check counts the bytes still to be written by downloads already running on
   the same file system, across every mirror directory in the JVM (each download's remaining length, known from the
   file table, reserved when it starts and released as it writes or ends), so concurrent downloads do not each pass
   the check and overshoot together. Write-through copies are checked but not reserved (they are a refresh's small
   new files).
5. **Local size.** The mirror directory reports the bytes it has on local disk: complete local files plus the bytes
   written so far to temporary files of downloads and write-throughs in flight (`AspenDirectory` or its mirror exposes
   it), cheap enough to call on every stats request (kept as a running total, not by listing the folder). Counting
   in-flight bytes keeps the cluster info honest while a shard is mid-download, when it matters most.
6. **Wait until local, on demand.** A call that waits, up to a time limit the caller gives, until the shown commit
   (or, for the NRT reader manager, the shown checkpoint) is fully local, and returns whether it is: for a user that
   wants serve-first off at a point of its choosing rather than in `open`. It does not fail when the time runs out or
   the free-space floor holds downloads back; it returns false and the caller decides.
7. **No local writes after close.** Once `close` has begun, the mirror creates and renames nothing in its folder:
   downloads in flight stop at their next chunk and delete their temporary file (best effort), and a download or
   write-through that completes after close does not commit its file. Today files in flight finish on their own after
   close. Without this, a download finishing after OpenSearch removed the shard folder could recreate files in it. The
   registry entry and `mirror.lock` are released as today.

`Prewarm` keeps skipping files not local in mirror mode: they are downloading whole, and warming them remotely would
double the transfer. A refresh on a hot replica whose new files are not yet local therefore serves them cold from
Aspen until they arrive; the primary's own new files are local at once through write-through.

### OpenSearch fork: local size from the directory factory

Today `Store` reports a local size of 0 when `isDataRemote()` and the full size otherwise, and the cluster info service
records the local size as the shard's size. A new extension point,
`IndexStorePlugin.DirectoryFactory.localSizeInBytes(Directory)` (`@ExperimentalApi`), lets a factory report how much
of a store with remote data is on the node's disk; its default keeps today's values (0 for remote data). `Store` asks
its factory through the `IndexModule` wrapper, as `isDataRemote` does. Behaviour is unchanged for every other
factory. Tests in OpenSearch's own suites, spotless, javadoc, as for the earlier extension points.

### This plugin

- **The node's tier.** A node setting, `aspen.node.tier`, `warm` (default) or `hot`, node-scoped, not dynamic. The
  operator also gives hot and warm nodes the node attribute their allocation filters use; the plugin does not read
  or require that attribute (its name is the operator's choice). The docs say to set both.
- **Mirrored shards.** On a hot node, `nodeDirectoryOptions` gives each shard directory `MirrorOptions` with the
  serve-first options on, the free-space floor and the node's block cache (for remote fallback reads). The mirror path
  is per shard, under the shard's own folder: `<shard path>/aspen-mirror` (the shard path holding its `_state` today).
  Most cleanup is then OpenSearch's (checked against the fork): `IndicesStore` deletes a relocated-away or
  no-longer-assigned copy's shard folder once the shard is active elsewhere (`deleteShardStore`, which removes the
  whole shard folder), and index deletion removes the index's folders, including shards not open on the node. A shard
  that comes back to a node whose folder is still there reuses the files (lucene-aspen checks them at open). The
  mirror is never read by recovery and never needed.
- **What OpenSearch does not clean up.** There is no startup sweep of stale shard folders: a mirror of a shard that
  moved elsewhere while its node was down stays until `IndicesStore` re-evaluates that shard (once every copy is
  active), which is acceptable for a cache and documented as such. A warm node deletes a leftover `aspen-mirror`
  under a shard folder when it opens that shard's directory (a node switched from hot to warm across a restart), and
  the plugin tolerates a leftover folder or files after a failed delete (OpenSearch retries the shard folder's
  deletion at a later cluster state change).
- **Warm nodes** are unchanged: remote mode with the node's block cache.
- **Closed indices** (`IndexMetadata.State.CLOSE`, whose shards stay allocated and open a read-only engine) open in
  remote mode on hot nodes too, and a leftover mirror of theirs is deleted as on a warm node: a closed index serves no
  searches, so downloading it whole would only spend disk and Aspen reads.
- **Serve-first switch.** A node setting, `aspen.mirror.serve_first`, default `true`. When `false`, a new hot copy is
  fully local before it serves: the directory still opens without waiting (the applier thread never waits); a peer
  recovery target (a new replica, or a relocation target) waits for the shown commit to be local (lucene-aspen
  feature 6) before its engine opens, off the applier thread; and replicas show a checkpoint only once it is local
  (today's mirror NRT behaviour). A relocation to a hot node then completes its hand-off only once the target's copy
  is local. The wait is bounded by `aspen.mirror.wait_timeout` (default 20 minutes, and never more than one minute
  under `indices.recovery.recovery_activity_timeout`, 30 minutes by default, past which OpenSearch fails a recovery
  that shows no activity); past it, or if the disk floor
  holds the download back, the copy serves anyway, reading remotely, with a warning: availability over the
  preference, never a failed recovery. Promotion and a primary's recovery (a restart, a lost primary allocated
  elsewhere) never wait, whatever the setting: waiting there would extend an outage.
- **Serve-first off is a preference, not a guarantee (call this out in the docs).** Operators may read
  `aspen.mirror.serve_first: false` as "a hot copy never serves until it is fully local". It does not mean that, and
  the documentation (`docs/Design.md`, the README and the setting's own description) must say so plainly, with the
  reasons:
  - *A bounded wait.* A new hot copy waits at most `aspen.mirror.wait_timeout` (20 minutes by default, capped at one
    minute under `indices.recovery.recovery_activity_timeout`, as OpenSearch fails a recovery idle that long) for its
    local copy. Without a bound, a shard larger than the node's free space, a download held back by the disk floor, or a
    slow Aspen system would leave a relocation or a new replica stuck for ever, with nothing to show the operator
    but a recovery that never ends. 20 minutes covers about 120 GB at 100 MB/s; the setting raises it, up to the cap
    (raise `indices.recovery.recovery_activity_timeout` too for more).
  - *Serve, not fail, at the limit.* Past the wait, or while the disk floor holds the download back, the copy serves
    anyway, reading what is not local from Aspen (as every warm copy does), and logs a warning naming the shard and
    how much is still remote. Failing the recovery instead would make OpenSearch retry the allocation up to
    `index.allocation.max_retries` times, each retry on a hot node meeting the same download and the same disk, and
    then leave the shard unassigned until `_cluster/reroute?retry_failed`: a stuck relocation stays on its source
    (harmless), but a new replica leaves the index yellow, with less search capacity and slower failover. Remote reads
    are always correct, so serving is the safer failure.
  - *Never on promotion or a primary's recovery.* A promoted replica, a primary recovering after a restart and a lost
    primary allocated on another node never wait, whatever the setting: until they finish the shard takes no writes
    (promotion) or serves nothing (a red shard), so a wait of up to 20 minutes would turn a failover of seconds into an
    outage. Only new replicas and relocation targets wait, as the existing copy keeps serving meanwhile; only the
    moment the new copy takes over is delayed.
- **Disk.** The free-space floor follows the cluster's high disk watermark
  (`cluster.routing.allocation.disk.watermark.high`, through a `DiskThresholdSettings` the plugin builds from the
  cluster service's settings, read at each check so it follows dynamic updates): a percentage or ratio becomes that
  share of the mirror's file system's total size as free bytes (90% used means 10% free), an absolute value is used
  as is. With `cluster.routing.allocation.disk.threshold_enabled: false` there is no floor, as the operator turned
  disk protection off. Mirroring stops before OpenSearch would start moving shards off the node; best effort, as
  described in lucene-aspen feature 4, and with OpenSearch's watermark checks as the backstop. The factory reports
  each mirrored shard's local size (lucene-aspen feature 5) through the fork's new extension point, so the cluster info
  and `DiskThresholdDecider` see real use. Known gap, accepted: a shard moving from a warm node to a hot one is
  charged its source copy's local size, 0, so the decider admits it without counting the download; the floor keeps the
  node safe, and the decider sees the real size once it is local.
- **Settings validation and docs.** `aspen.node.tier`, `aspen.mirror.serve_first` and `aspen.mirror.wait_timeout`
  join `AspenNodeSettings`; set on a node without `aspen.client.config`, they are reported with the cache settings'
  warning. Changing a node's tier across a restart is supported: hot to warm deletes each shard's mirror as it opens;
  warm to hot downloads, serving first.

### Behaviour, end to end

- **Warm to hot.** ISM (or an operator) changes the index's allocation filter. Each shard relocates, copy-free, to a
  hot node: the target opens the mirror without waiting, recovers as a replica, takes the writer role at hand-off and
  serves at once, reading remotely; its copy fills in the background and reads switch to it file by file. Each hot
  replica downloads its own full copy. Aspen read load for a tier move is the index's size times its copies on hot
  nodes.
- **Hot to warm.** The target on a warm node serves in remote mode; once the relocation is done, OpenSearch deletes
  the source's shard folder, mirror included.
- **Promotion on a hot node.** The replica's mirror is already filling or full; under `write.lock` the mirror lists
  the file table as is and reads what is not local remotely, as it does today.
- **Restart.** A hot node restarted reuses the complete local files of shards that come back to it.
- **Moving away mid-download.** The source closes its directory (lucene-aspen feature 7: no local writes after
  close), then OpenSearch removes its shard folder once the shard is active elsewhere.
- **Index deletion.** OpenSearch deletes the index's local folders on every node; the cluster manager deletes the
  Aspen indices, as today.

## Tests

- lucene-aspen, in its suites: open without waiting (newest commit shown at once, remote reads, then local); show
  first on refresh and for NRT checkpoints; switching inputs (master, clones, slices, positions kept, concurrent reads
  across the switch, a failed local open staying remote, the sweep not removing a switched input's file); the free-space
  floor (holding back and resuming, and concurrent downloads reserving their remaining bytes); the local size total,
  in-flight bytes included; waiting until local (true, and false at the time limit or under the floor); no local
  writes after close with downloads in flight; `BaseDirectoryTestCase` in the serve-first mode.
- The fork: `localSizeInBytes` default and a factory override reaching `StoreStats` and the cluster info.
- Here, on the in-process cluster: a hot node mirrors under the shard path, a warm one does not; a warm-to-hot
  relocation hands off without waiting for the download and its reads end local; hot-to-warm and index deletion remove
  the mirror folder, including a move away mid-download; a restarted hot node reuses its files; a node restarted from
  hot to warm deletes its leftover mirrors; the local size reaches the cluster info; serve-first off makes a relocation
  hand-off wait for the copy, serves at the time limit, and never delays a promotion; the floor holds downloads back.
  `scripts/check-plugin-aspen.sh` runs a hot node
  against a real Aspen system and checks mirror files under the shard path (no file access denied).

## Docs

The behaviour of `aspen.mirror.serve_first: false` and its reasons ("Serve-first off is a preference, not a
guarantee" above) are stated explicitly in `docs/Design.md`, in the README and in the setting's own scaladoc, as it
could surprise an operator.

`docs/Design.md`: a "Hot and warm tiers" section (settings, mirror path, serve-first, disk, behaviour), the fork
section's new extension point, the route B table's hot tier row, operational requirements (hot nodes need local disk
for their shards' full size), Open work (the tiering API). README: the modes table and drawbacks. `Todo.txt`: the
tiering API as a later item.

## Calls made after the builder check (the user's to confirm)

- Close stops local writes (lucene-aspen feature 7), rather than the plugin only tolerating leftovers.
- Serve-first off waits at most `aspen.mirror.wait_timeout` (20 minutes, capped under OpenSearch's recovery activity
  timeout; found while planning: the 30 minutes first proposed equals that timeout's default, so OpenSearch would have
  failed the recovery first), then serves remotely with a warning; it
  never fails a recovery, and never applies to promotion or a primary's recovery.
- The disk floor is best effort with JVM-wide reservations for downloads in flight, not a hard guarantee; no floor
  when disk thresholds are disabled.
- Reported local size includes in-flight temporary bytes.
- Warm nodes delete leftover mirrors when they open a shard; lingering mirrors of shards that moved while their node
  was down are accepted until OpenSearch's `IndicesStore` removes them.
- Changing a node's tier across a restart is supported.

## Left to the builder

Names of lucene-aspen options and methods; how switching inputs are built (as long as the behaviour above holds);
where in recovery the serve-first-off wait sits (before the engine opens, off the applier thread); the folder name if
`aspen-mirror` clashes with anything OpenSearch keeps in a shard folder; test fixtures for disk-full and slow-download
cases.
