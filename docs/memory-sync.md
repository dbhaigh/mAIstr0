# Memory and task-history synchronization

Joined nodes synchronize memory and task history with the orchestrator.
Standalone peer clusters use the elected leader to relay records between
healthy members. Memory and task-history synchronization are separate from
inference requests and use bounded HTTP transfers.

## Protocol behavior

Stores attach optional origin and sequence metadata to records and keep
per-peer watermarks. Version 3 exchanges watermark-based updates and supports
quiet-window debounce, bounded jitter, gzip for payloads of at least 1 KiB
when it reduces size, and empty-response optimization. Protocol v2 pagination
remains supported. Older or unsupported peers use the full-snapshot
compatibility path; a watermark ahead of local state also triggers a full
snapshot.

The [snapshot transport](../internal/memorysync/snapshot.go) parses GET
headers for both memory and task history. Peer watermarks describe prior
acknowledgements, not an initial page cursor. A continuation carries both
the cursor and the first page's upper bound. An append above that bound
waits for the next pull. Only an empty initial v3 response can use 204;
an empty continuation still has a JSON body.

The coordinator and worker use the same memory page writer, including
compression and the 413 response for a single oversized record. Endpoints
retain admission, diagnostics and store availability policy: a worker checks
membership first and returns 503 without a store; a coordinator with no
store retains its legacy v1 response with null record arrays. An unreadable
store is an error, not an empty snapshot. [Task history](../internal/tasksync/transport.go)
retains its separate record selection, pagination and response body. A task
page is selected from the live history under the manager's read lock, and
accepted task replicas are saved in batches of up to 256 tasks per bbolt
transaction. If a task has no ID or cannot be encoded for comparison,
earlier accepted tasks are saved before returning the error. A failed
store write exposes only the committed prefix, not the rest of the batch.

Merges are idempotent. Experience records retain fingerprint-based
deduplication, facts retain their last-writer-wins tie rules, and legacy
records are backfilled when databases are opened without changing their
existing fields. A receiver advances its peer watermark only after a transfer
has completed; intermediate pages do not advance it.

The bbolt adapter writes a large snapshot in transactions of about 2 MiB
of records. A sequence reservation prevents reuse but is not an acknowledgement.
This applies to incoming sequences, sequences assigned to legacy records
without metadata, and local revisions produced by combining dialogue turns.
Only the final transaction publishes the merge's origin and peer watermarks.
The in-memory store validates all fact keys before applying any records.

After a failed bbolt merge, local queries can see committed chunks, but sync
reads omit records above the published watermark, including after restart.
A continuation cannot raise the server's published bound. Retrying a
legacy import can publish an already stored record even if the retry inserts
nothing: facts, aggregates and dialogues retain their assigned positions,
and experiences are matched by fingerprint in the source's unpublished
index range. No new bucket, key or wire field is needed.

These are per-merge guarantees, not atomic replacement or gap detection.
Watermarks are maxima. A different successful write for the same origin
can advance its position independently, including a new local write on a
reset node recovering its own old records. A sender advertising a position
past records it omitted can still require a full resync.

For incremental pushes, the sender uses the watermarks captured with the
outgoing snapshot. A task created during a push is not acknowledged by that
push. The bbolt peer cache merges positions by origin so an older post-commit
callback cannot undo a newer acknowledgement. These positions are not proof
that a peer still has the data after a store reset.

Workers recheck the selected coordinator or standalone leader after decoding
task and memory replicas, before importing them. Losing local authority
stops subsequent page sends; it cannot recall a page already sent. See the
[failure-mode matrix](./distributed-guarantees.md#failure-mode-test-matrix).

The bbolt adapter maintains an additive synchronization index ordered by
origin, sequence, record kind, and record key. Existing stores rebuild the
index once during open; the original buckets and wire records are unchanged.
Version 2/3 GET pagination reads only one bounded page from this index instead
of materializing, filtering, and sorting a complete snapshot for every HTTP
request. In-memory and other custom stores retain the snapshot compatibility
pager.

The heartbeat interval adapts through 5, 15, 30, and 60 seconds according to
watermark progress. Store-change notifications can trigger an earlier pass
after a 500 ms quiet window. The heartbeat remains a hard backstop even while
changes continue arriving. Task-history collection has a short startup wait.

## Limits and observability

Memory and task-history requests default to 64 MiB and a 10-minute timeout.
Configuration can raise the per-request limit to 256 MiB and the timeout to
3600 seconds. A single record larger than the active limit is rejected
explicitly. Each continuation must advance at least one origin without
losing progress on another. Pulls reject a non-legacy position beyond the
bound or a changed upper watermark, including on the final page. A rejected
pull does not import partial records or advance the persisted peer watermark.

Dashboard [task-list pagination](./api.md#tasks-and-workflows) uses a separate
cursor and a 64 MiB ceiling even when the configured sync limit is higher.

The `/metrics` endpoint exposes bounded sync-page counters and peer watermark
lag. Task-history and memory-sync diagnostic logs do not print record contents
to the console.

The [sync traffic note](./sync-traffic.md) records the idle five-node and fresh
three-node benchmark setups, plus a 10,000-record task-history transfer
comparison. The [Phase 3 benchmarks](./performance-evaluation.md#phase-3-memory-and-task-history-sync-2026-12-20)
measure memory and task-history transfers and merges from 10K to 1M
records. The
[porting guide](../contracts/PORTING.md) documents mixed-version wire
compatibility.
