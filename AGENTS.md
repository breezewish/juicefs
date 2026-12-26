# AGENTS.md

## Workflow Principles

- **NEVER** use git to discard or revert any changes not made by you - they are purposely changed by user and you should live with that.

## Documented Divergences

This repo is a fork of upstream JuiceFS (https://github.com/juicedata/juicefs). We intend to keep the codebase as close as possible to upstream, but we also need to make some customizations to better fit our use cases and requirements.

Unless explicitly documented below, changes should preserve parity. Files in docs/ are intentionally leave unchanged even when behavior is changed, as they are only used by upstream.

When introducing new changes, first identify whether it is a divergence from upstream or it makes the code more aligned with upstream. Divergences must be documented in places below to avoid regression when syncing changes from upstream:

- Record divergences in this file, keep words concise but clear, be specific about the new behavior. No need to cover details, just the high level idea and the rationale.
- Record divergences in doc comments.
- Cover divergences via proper tests (unit / end to end).

### Concurrent metadata backup staging

- Each metadata backup owns a private temporary directory until upload returns.
  Independent mounts can use the same timestamp-based object key without
  truncating or unlinking another mount's local dump. Remote keys and retention
  stay unchanged. This fixes an upstream staging collision, not a new backup
  format or run9-specific retention policy.
- `pkg/vfs/backup_isolation_test.go` covers the deterministic overlap;
  run9's `scripts/test-concurrent-metadata-backup.py` covers real Badger/FUSE mounts.

### Makefile targets

- A new target named `juicefs.run9` is introduced.
  It is the same as `juicefs` build target, just renamed to make it clear that it is for the run9 fork.

Related files:

- `Makefile`

### Badger

- Accept `badger://path?nextchunk=<n>` as the metadata address. Only the query param `nextchunk` is supported. When `nextchunk` is set, it overrides the value of `CnextChunk`. Overriding `CnextChunk` is the core of ensuring forked metadata will not conflict with the original metadata when both are mounted. `nextchunk` is allowed to be set to any value. The caller is responsible for ensuring the value is properly set to avoid conflicts. If `nextchunk` is not set, it means nextchunk will not be overridden (upstream original behavior is preserved).

- When `nextchunk` is set, run9 also writes `Crun9NextChunkLimit` and rejects `NewSlice` after that writable epoch range is exhausted. This keeps one prepared metadata lineage inside one owned slice-id epoch range.

- A customized Badger dependency supports SkipWAL and avoids directory size scans when metrics are disabled. run9 disables Badger metrics for per-snap metadata, so the scan would add remote filesystem round trips without producing metrics.

- run9 forces badger `ValueLogFileSize` down to `64 MiB` when opening metadata. run9 keeps badger directories inside the shared_meta JuiceFS mount, and the upstream `1 GiB` default preallocates `2 GiB` `*.vlog` files. In production this has surfaced as dangling vlog entries and `DB.Close` truncate `ENOENT` on the outer JuiceFS/FUSE layer during finalize, so run9 keeps the value logs small to stay on the boring path.

- run9 disables Badger's local `LOCK` file guard. run9rt already holds the distributed per-snap lock before opening writable metadata, while immutable readers use a private clone. The duplicate local guard only adds shared-FUSE metadata round trips to first mount.

- Accept `badger://path?readonly=1` and open Badger in its native read-only mode. This is used only for immutable metadata clones held by the run9 file gateway; it cannot be combined with `nextchunk`.

Related files:

- `pkg/meta/base.go`
- `pkg/meta/tkv_badger.go`
- `pkg/meta/tkv_badger_nextchunk_test.go`
- `pkg/meta/tkv_badger_options_test.go`
- `go.mod`

### Redis Batch Clone

- Redis range copies and ordinary single-entry clones watch source chunk lists
  before reading them. Compaction does not change the inode key; watching only
  that key can publish references after their objects have been deleted. A
  concurrent compaction now retries the copy transaction, as batch clone already
  does. Covered by `pkg/meta/redis_copy_compaction_run9_test.go`.

- Redis metadata clones all non-directory entries in one watched transaction,
  using pipelined reads and one atomic publish. This keeps run9 snap forks from
  issuing one Redis transaction per Badger metadata file under burst load.

Related files:

- `pkg/meta/redis_batch_clone_run9.go`

### Run9 Fork Checkpoint GC

- Before object deletion, checkpoint GC logs its checkpoint file hashes, exact
  effective ranges and complete checksummed retained-slice set. Bounded parts
  go directly to the existing runtime CloudWatch log file when `RUN9_LOG_DIR`
  is configured; missing audit output fails before deletion. This retains the
  authorization evidence after newer checkpoints prune the original metadata.
  Implementation: `cmd/run9_checkpoint_audit.go`.

- Badger mounts with online deletion disabled mask a bounded compaction prefix
  with the untouched tail before reading objects. Checkpoint GC may already
  have collected overwritten prefix references; tail-covered bytes become holes
  only in the replacement prefix, while the atomic metadata edit keeps the tail.
  The original prefix bounds, reference retirement and batch limit stay intact.
  Sources: `pkg/meta/run9_compaction.go`, `pkg/meta/run9_compaction_test.go`.

- Maintenance checkpoint scans copy immutable metadata into a private host-local
  temporary directory before opening Badger. Shared-FUSE page read failures must
  surface as ordinary file errors, not SIGBUS from mmap. The copy is removed
  after shutdown; foreground Fork capture keeps its existing path.

- The object work deadline interrupts waiting for listing results and deletion admission.
  Deletion workers have no pending backlog; unadmitted matches roll the cursor
  back to the start of their batch, while admitted batches retain IO grace.
  A batch still deleting when the IO grace ends makes the round partial: the
  cursor precedes the earliest interrupted batch and `unconfirmed_objects`
  counts its objects. Caller cancellation and other delete failures still fail
  the round.

- `gc-checkpoint` retains every slice in each direct child's immutable fork
  checkpoint. The first strict scan stores a checksummed slice list; unreadable
  evidence falls back to the child's allocation bound. Cached reads use no
  metadata scan budget. Failed scans retain by the fork bound for the rest of
  that pass without rescanning, and are retried in a later pass. These records
  let pending rounds advance without a separate metadata scan cursor.
- The `--fork-checkpoints` flag makes older helpers reject requests whose
  deletion ranges require these additional retention proofs.
- Badger file clones always receive one link, including clones of unlinked
  open files, so named clones remain visible to strict checkpoint scans.

Related files:

- `cmd/run9_checkpoint.go`
- `cmd/run9_fork_checkpoint.go`
- `pkg/meta/run9_checkpoint.go`
- `pkg/meta/tkv.go`

### Immutable Read View Server

- The hidden `serve-read-view` command holds one immutable Badger generation and its object storage client open, and serves GET, HEAD, Range, conditional requests, bounded directory listings, and bounded doublestar globs over regular files through a mode-0600 Unix socket. Requests may select a filesystem root; absolute and relative symlinks remain confined to that root. Glob traversal stays inside the reader so remote callers need only one request. A Glob may apply root and nested `.gitignore` files before matching and limiting, with semantics and resource bounds kept identical to run9's online reader.
- A request may name paths below its filesystem root that it may see but not read (`X-Run9-File-Deny`), as in run9's online reader. Reading one, or anything below it, by whatever link, is `403`; an archive leaves it out and a glob does not enter it. The answer repeats the header, so a caller can tell this reader from one that does not know it. Covered by `cmd/run9_read_view_deny_test.go`.
- On Linux the same reader can open a caller-owned local projection of an immutable ext4 Snap. The caller mounts it inside an isolated appliance. Mixed local and JuiceFS sources use the same HTTP, symlink, Range, listing and glob rules. Directory pages retain only the requested number of names while sorting.
- Online capture accepts a bounded 1 MiB command frame for a batch of independent descendants. This includes 64 forks of a Root and a Volume without truncating their paths.

- Listings and file/directory responses report the guest-visible permission bits, identical to run9's online reader: the BoxLite override-stat mode when present, otherwise the inode mode. A guest `chmod` may exist only in the override, so the inode mode alone would drop executable bits.

- `pkg/fs.FileSystem.ReadDirPage` provides bounded, name-cursor directory reads for the immutable reader. It uses a Badger key scan directly instead of materializing the complete directory; other metadata backends keep their upstream contract unchanged.

Related files:

- `cmd/main.go`
- `cmd/run9_read_view.go`
- `cmd/run9_read_view_glob.go`
- `cmd/run9_read_view_glob_gitignore.go`
- `cmd/run9_read_view_deny.go`
- `cmd/run9_read_view_deny_test.go`
- `cmd/run9_read_view_test.go`
- `pkg/meta/run9_readdir_page.go`
- `pkg/fs/run9_readdir_page.go`
- `pkg/fs/run9_readdir_page_test.go`

### Meta tests hygiene

- Badger-related unit tests use `t.TempDir()` instead of fixed relative paths to avoid leaving large badger files under `pkg/meta/` after running `go test`.

Related files:

- `pkg/meta/tkv_test.go`
- `pkg/meta/load_dump_test.go`

### Concurrent log level changes

- `SetLogLevel` uses Logrus's atomic setter so command initialization does not race with background logging. Covered by `pkg/utils/logger_test.go` under the race detector.

### Shared read cancellation

- A live block reader retries a shared download cancelled by another reader, without consuming its VFS storage-error retry budget. Its own cancellation and actual download errors still propagate; shared page references are released before retrying. This prevents cancelled readahead from turning unrelated reads into EIO under concurrent file access. Covered by `pkg/chunk/cached_store_cancel_test.go`.

### Returned read failures

- VFS reads returning EIO log `read_request_failed` with format, inode, caller
  PID/UID, offset and requested/returned byte counts. This distinguishes a
  returned FUSE error from an internal speculative slice-read warning, without
  extra metadata I/O on the failure path. Intentional cache-only warmup misses
  are excluded. Kernel readahead or application retries still require separate
  outcome evidence; the event alone does not prove data loss.
- Sources: `pkg/vfs/vfs.go`, `pkg/vfs/run9_read_error_test.go`.

### Usage reporting disabled by default

- Usage reporting is always disabled by default.

Related files:

- `cmd/flags.go`

### Immutable Shared Block Cache

- `--shared-cache-dir` adds one pre-populated read-only cache source after the
  mount's private cache. JuiceFS never writes, stages, evicts, removes, or
  repairs files there; misses continue through the normal object-store path and
  downloaded blocks follow the normal clean/private cache destination below.

Related files:

- `cmd/flags.go`
- `cmd/mount.go`
- `pkg/chunk/cached_store.go`
- `pkg/chunk/cached_store_shared_cache_fork.go`
- `pkg/chunk/cached_store_shared_cache_fork_test.go`

### Remote-backed Clean Cache

- `--clean-cache-dir` shares immutable blocks by volume UUID and object key,
  after private writeback and read-only prewarm lookup. Normal remote reads and
  admitted successful uploads populate it instead of private read-cache copies.
- Raw staging stays mount-private. Only successful PUT permits clean publication
  and removal of private recovery links; cache admission never proves durability.
- Complete checksummed blocks use unique temporary files and atomic no-replace
  links. There is no per-process existence index or cross-process download lock.
- `clean-cache-prune` owns host-wide byte/item watermarks and disk/inode headroom;
  its only lock serializes cleaners. It never visits staging or prewarm roots.
- Private cache free-space flags are atomic because the background checker and
  staging/cache admission run concurrently (covered by clean-cache race tests).

Related files:

- `pkg/chunk/clean_cache_run9.go`
- `pkg/chunk/clean_cache_prune_run9.go`
- `pkg/chunk/clean_cache_run9_test.go`
- `cmd/clean_cache_run9.go`
- `cmd/run9_read_view.go`
- `pkg/chunk/disk_cache.go`

### Badger Close Safely

- Empty run9 format can initialize the new rootfs directory's guest UID/GID and
  Unix mode in the same metadata transaction as its inode and allocation fence.
  Guest metadata uses `user.containers.override_stat`; host inode access stays
  runtime-owned. This is creation-only, never a mount-time chmod/chown policy.
  Implementation: `cmd/run9_format_empty.go`, `pkg/meta/run9_empty_filesystem.go`.

- Metadata client is explicitly shut down after format via `m.Shutdown()`. It prevents a bug where badger is not properly closed when format exits. As badger is customized without WAL, not closing it properly can cause data corruption as data is still in memtable and not flushed to disk.

  TODO: Find a way to ensure memtables are flushed even on fatal/abnormal exits (e.g. `logger.Fatalf` / `os.Exit` bypass defers), so we don't rely on always calling `Shutdown()`.

- Metadata client is explicitly shut down when mount exits via `metaCli.Shutdown()` for the same reason.

Related files:

- `cmd/format.go`
- `cmd/format_test.go`
- `cmd/mount.go`
- `cmd/mount_shutdown_fork.go`
- `cmd/mount_unix.go`
- `cmd/mount_shutdown_test.go`

### Mount Supervisor Cleanup

- When `JFS_RUN9_SUPERVISOR_RECORD` is set, the background mount supervisor writes its pid + starttime to that record file before launching the child mount process. run9rt uses that identity to kill the supervisor if startup later fails before a normal `umount-finalize` path can prove and clean it up.

- When `JFS_RUN9_MOUNT_RECORD` is set, the background mount child writes its own pid + starttime as soon as stage 3 starts. run9rt uses that identity to trust the live mount process before JuiceFS publishes `.jfs.config`, so box cold start no longer pays an extra wait for that file.

Related files:

- `cmd/mount.go`
- `cmd/mount_run9_supervisor_record_fork.go`
- `cmd/mount_run9_supervisor_record_fork_test.go`
- `cmd/mount_run9_mount_record.go`
- `cmd/mount_run9_mount_record_fork.go`
- `cmd/mount_run9_mount_record_fork_test.go`

### Mount Daemons Survive Memory Pressure

- The mount supervisor never kills its child for inactivity. Upstream kills it
  after about 60s without a completed stat of the mount point. In run9 only the
  shared metadata mounts use the supervisor, and their consumers keep Badger
  files open. A killed child dumps no handle state, so the restarted child
  answers every open file with EBADF; the deadlock branch aborts the FUSE
  connection. Production memory pressure (2026-11-09) made a healthy mount slow,
  the watchdog killed it and every Box on the host lost its metadata files.
- Verified on a real host by stalling the child longer than the old timeout;
  there is no unit test because the divergence removes code.
- Every stage-3 mount process sets its own `oom_score_adj` to -1000. Upstream
  sets it only in the supervisor and lets the child inherit it; run9rt starts
  per-Box mounts directly in stage 3, which left them as ordinary OOM victims
  next to the Box VMs that overcommit host memory. Trade-off: a mount that leaks
  memory is never OOM-killed either (`GOMEMLIMIT` is soft); killing it would
  break its Box just the same, so the host is replaced instead. The data-plane
  shared metadata mount also runs in stage 3 (`JFS_SUPERVISOR=systemd`).
- `PR_SET_IO_FLUSHER` is not set in stage 3: the prctl marks only the calling
  OS thread, so it would not cover the threads a Go process serves FUSE from.

Related files:

- `cmd/mount.go`
- `cmd/mount_unix.go`

### Umount with Finalize Semantics

- Mount config discovery and finalization share the requested finalize deadline.
  A short FUSE discovery timeout must not kill an unflushed writer during host
  reclaim stalls; process identity and successful ACK remain mandatory.

- New command `juicefs umount-finalize <mountpoint>`: strict finalize semantics for badger (SkipWAL=true). It sends `SIGUSR2` to the mount daemon and returns success only after receiving a success finalize ack written by the mount daemon.
  - A short force-umount observation is done in parallel, but it does not affect correctness (ack is the source of truth).

- Mount daemon handles `SIGUSR2` by quiescing FUSE, flushing VFS, draining writeback uploads, closing metadata session, shutting down metadata/object storage, writing finalize ack atomically, then exiting with `0` on success or `meta.UmountCode` on failure.

- `umount-finalize` writes a request file alongside the ack path to pass `--finalize-timeout` to the mount daemon. The mount daemon uses it to bound `WaitForUploadDrain(ctx)` and always writes a terminal ack (error/panic) before the caller times out (small headroom is reserved).

- `cachedStore.WaitForUploadDrain(ctx)` to wait for pending writeback uploads and empty `rawstaging` across all cache dirs.

- During `WaitForUploadDrain(ctx)`, finalize actively re-queues current pending items that are not already uploading, so drain proof does not depend on the background delayed-upload scanner to make progress.

- When a pending block still exists in bookkeeping but its `rawstaging` path is gone, both `uploadStagingFile()` and `cachedStore.WaitForUploadDrain(ctx)` recover only if the keyed cache copy can still be fully read and verified with the configured checksum, or if the remote object can already be fully read and decompressed to the original block size. Missing or corrupt local copies stay fatal unless the remote object proves that the pending upload has already completed, so finalize keeps exposing real data-loss evidence instead of timing out or silently degrading.

- Disk-cache recovery for such pending blocks opens the keyed cache hardlink directly and does not trust the in-memory cache key index. The index is an accelerator and may miss a still-existing hardlink during cache scan races; pending upload recovery must use the filesystem copy as the authoritative recovery source.

- Chunk unit tests avoid `mockey` (assembly-based monkey patching; Go version/arch sensitive). Instead, tests override small package-level function variables like `diskUsageFn` / `statPathForUploadDrain`.

Related files:

- `cmd/main.go`
- `cmd/fork_finalize_shared_fork.go`
- `cmd/umount_finalize_fork.go`
- `cmd/umount_finalize_fork_windows.go`
- `cmd/mount_unix.go`
- `cmd/mount_finalize_fork_linux.go`
- `cmd/mount_finalize_fork_nonlinux.go`
- `pkg/chunk/cached_store.go`
- `pkg/chunk/cached_store_finalize_fork.go`
- `pkg/chunk/cached_store_test.go`
- `cmd/umount_finalize_fork_test.go`
- `cmd/umount_finalize_fork_linux_test.go`
- `cmd/mount_finalize_fork_linux_test.go`
- `pkg/chunk/cached_store_finalize_fork_test.go`

### Deferred File Fsync Flush

- When `JFS_DEFER_FSYNC_FLUSH=1` is set, file `fsync` returns without forcing the current file handle to flush its writer. This is only valid for callers that use a stronger publish fence, such as `umount-finalize`, before the data becomes forkable or externally visible. The option keeps block-disk workloads from fragmenting JuiceFS writeback into tiny per-guest-fsync uploads.
- `juicefs flush-drain <mountpoint>` uses an owner-only Unix socket with a response per request after `FlushAll("")` plus writeback upload drain. Concurrent callers queue within their own deadline instead of sharing request/ack files or losing signals. Unlike `umount-finalize`, it keeps FUSE, metadata, object storage, and the mount daemon alive. Flush and capture exclude each other; terminal teardown waits for actual completion of `FlushAll`, even after caller cancellation. Existing mount daemons must be upgraded before using the new command; it does not fall back to the unsafe signal protocol.

Related files:

- `cmd/mount.go`
- `cmd/main.go`
- `cmd/flush_drain_fork.go`
- `cmd/flush_drain_fork_other.go`
- `cmd/mount_flush_drain_fork_linux.go`
- `cmd/mount_flush_drain_fork_linux_test.go`
- `pkg/vfs/vfs.go`
- `pkg/vfs/vfs_test.go`

### Run9 Deleted Snap Object GC

- Writable run9 mounts capture the allocation start before NewSession and return
  it only in a successful finalize ack. Finalize never scans slice references.
  run9rt clones the closed metadata before releasing its existing lifecycle lock.
  `gc-retired-slices` opens only those immutable clones in native read-only mode,
  pages through negative K references in the lifecycle's allocation interval,
  deletes exact object keys, and checkpoints each completely deleted page.
  Small slices accumulate across metadata reads to target 1,024 actual object
  keys per delete/checkpoint batch, with a 4,096-record scan bound and the same
  65,536-key memory ceiling. Worst-case slice sizes still bound individual reads;
  they no longer force tiny remote DELETE batches for ordinary small slices.
  Per-turn budgets pause rather than truncate lifetime coverage. The two-minute
  work budget stops new pages; a separate 15-second IO grace lets the current
  page checkpoint without turning normal budget exhaustion into a failed task.
  Caller cancellation and the hard IO deadline still report errors. Failed tasks
  use future directory mtime for retry backoff; partial deletes remain counted.
  Tasks run oldest-mtime first; unfinished tasks persist their last turn in the
  same mtime so large tasks cannot starve waiting tasks across invocations.
  No writable metadata, staging, lineage epoch, or online DeleteSlice changes.
  Snapshot open/scan failures return errors rather than terminating maintenance.
  Implementation: `pkg/meta/run9_retired_slices.go`, `cmd/run9_retired_slices.go`,
  `cmd/run9_slice_allocation.go`.

- Hidden internal commands `list-live-slices`, `describe-format`, and `gc-slice-ranges` expose the minimal metadata and object-store operations needed by run9rt deleted snap object GC.
- `list-live-slices` reports the format name, object block layout, and slice ids/sizes from one metadata DB; run9rt passes `--scan-pending` when materializing manifests from metadata state instead of only the live view.
- `describe-format` reports the persisted object storage descriptor and object layout so runtime can operate after candidate metadata has been removed, and also seeds a prepared writable epoch through the `?nextchunk=` badger path.
- `gc-slice-ranges` lists only the loaded format prefix, parses `slice_id` from object keys, and deletes only keys whose `slice_id` falls within the requested ranges. It may stop early at `max_delete_objects` and return `has_more=true`.
- S3 listing and bulk deletion allow at most four provider SDK attempts for transient failures; caller cancellation and permanent errors still propagate. Foreground object reads and writes retain their existing retry policy.
- Bulk S3 deletion shares the SDK adaptive throttle limiter across batches and
  workers of one storage client. It reduces admission after SlowDown without
  delaying foreground reads/writes or listing. The bounded outer GC retry keeps
  the last provider failure when cancellation interrupts its retry wait.
- Range GC and accounting propagate object listing failures after provider SDK retries, rather than retrying forever until the worker deadline. Partial scans never produce successful accounting or GC completion. Alternative listing is used only when paged listing is unsupported.
- Accounting discovers actual million-ID chunk directories through delimited listing, including the extra hash-layout level, and scans only directories intersecting requested ownership with at most sixteen concurrent listings. This leaves deadline headroom for large lineages and worker startup without extending the request budget. Fixed leading-digit partitions can serialize large epoch lineages; directory partitions bound worker load while sharing that work. It publishes totals only after discovery and every partition succeed, including zero accounts for empty storage.
- When the loaded storage is sharded, range deletion reuses bulk delete and fans out independent shard groups in parallel so GC does not serialize shard-local deletes.
- Delimited listing workers observe a cancellable context instead of racing on
  the recursive walker's error variable; coarse-GC race tests cover this path.

Related files:

- `cmd/main.go`
- `cmd/run9_gc.go`
- `cmd/run9_gc_test.go`

## Important: Isolating Divergences

Prefer to use a new file to isolate changed logic from upstream JuiceFS, and keep the original file as a subset of the upstream's file, if the changed logic is significant. In this way, we can easily learn what has changed from upstream, and reduce merge conflicts when syncing from upstream.

Divergences should be committed using `run9: ...` as the commit message prefix, so that they can be easily identified in the commit history.

## Divergences Engineering Rules

This project requires extremely high code quality and maintainability. Best engineering practices must be followed at all times.

The rules below are some typical principles, applied to divergences. They are not exhaustive, and you must always use your best judgment to **write the cleanest code possible**. You must always clean up and refactor immediately when you see opportunities or any violations of these engineering rules.

For non-divergent code, we should keep as it is in upstream as much as possible, even if it may not be the best code.

### Core Principles: Simplicity & Readability

- Boring Code - Obvious, self-explanatory > clever, minimize cognitive load
- Single Responsibility - One function, one job
- Explicit over Implicit - Clear is better than concise
- Meaningful Abstractions - Only when they reduce cognitive load
- Keep DRY - Only if it does not conflict with the above principles

### Better Maintainability

- Keep the public API surface minimal; prefer reusing existing methods
- Don't treat "looks similar" as "equivalent"
- Abstractions must be meaningful
- Keep certainty, single source of truth - e.g. don't introduce "optional" unless absolutely necessary
- Always add clear, concise and explicit doc comments for public APIs, complex logic, and non-obvious code

### Naming Symbols

- Choosing the name that needs the least explanation, consider: verb clarity, noun specificity, context
- Name tests by behavior and expectation (e.g. `test_restore_keyspace_with_failed_store`).

## Online Fork capture

- Managed writable mounts expose an owner-local capture socket. A VFS write barrier seals writes and captures a fixed set of staged uploads; PUT completion, rather than staging, makes an object durable.
- Badger access participates in a lifecycle gate. Capture uses native Close, complete-file COW, and Open with the original options, preserving the mount session and allocator. Paged scans release the gate before invoking callbacks to avoid nested database-access deadlocks.
- The captured `CnextChunk` advances the current mount's retired-slice GC floor. It includes cached allocation reservations and never rolls back; finalize serializes with captures and pending upload waits.
- The hidden `prepare-fork` command removes inherited session-owned state only from a private candidate. It runs outside the source mount process, isolating candidate Badger failures from the running parent. It then prints the candidate's usage (`used_space`, `used_inodes`, as `juicefs status` computes them) as one JSON object, so run9rt does not reopen the candidate to size it (`pkg/meta/run9_metadata_prepare_test.go`).
- Sources: `cmd/run9_capture_linux.go`, `cmd/run9_prepare_fork.go`, `pkg/meta/run9_metadata_capture_linux.go`, `pkg/meta/run9_metadata_prepare.go`, `pkg/chunk/pending_uploads_run9.go`; coverage includes metadata reopen/copy failures, fixed upload sets and real VM online Fork tests in run9.

## OverlayFS whiteouts

- Badger metadata supports `RENAME_WHITEOUT`: the source character device
  (0:0, mode 000) and destination rename commit in one KV transaction, so online
  Snap capture cannot observe an intermediate state.
- Whiteouts consume normal inode/directory/user/group quota and inherit the
  source parent's setgid group. Other metadata backends return `ENOTSUP`.
- `pkg/meta/run9_rename_whiteout_test.go` covers replacement, no-replace failure,
  cross-directory hardlinks, setgid inheritance, quota failure and Badger reopen.

## Run9 live owned bytes

- Managed writable Badger mounts track the unique own slices still reachable
  through linked regular files, excluding inherited slices. Dirty metadata
  ranges are recounted in the background so Box storage can follow changes
  without listing objects or scanning all metadata on every write.
- Fork capture pins a Badger read snapshot of exactly the captured metadata
  while it still holds the database lock, and records its protected slices in
  the background once the caller proceeds with the Fork; samples are withheld
  until then. Only one Fork snapshot exists at a time; the next capture and
  database close wait for it, and stopping the count cancels it. Unique
  references and a signed baseline preserve counts across reflinks and
  membership changes.
  Initialization runs before writers within a shared five-second budget; failures
  or budget exhaustion disable this optional counter and log duration/error,
  rather than consuming mount readiness and invalidating user data.
  Finalize settles the count within its deadline and returns it alongside the
  allocation boundary. A counter basis identifies discontinuous resets.
- Sources and coverage: `pkg/meta/run9_owned_bytes.go`,
  `pkg/meta/run9_owned_bytes_test.go`, `pkg/meta/run9_metadata_capture_linux.go`,
  `pkg/meta/tkv_badger.go`, `cmd/run9_slice_allocation.go`,
  `cmd/run9_capture_linux.go`, and `cmd/mount_finalize_fork_linux.go`.
