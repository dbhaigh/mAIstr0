package orchestrator

import (
	"context"
	"net/http"
	"sync"
	"sync/atomic"

	"github.com/maistr0/maistr0/internal/cluster"
	"github.com/maistr0/maistr0/internal/memory"
	"github.com/maistr0/maistr0/internal/taskmgr"
)

type syncerAPI interface {
	taskHistorySyncLoop(context.Context)
	syncTaskHistory()
	recoverTaskHistory()
	mergeMemorySnapshot(memory.Snapshot, string) error
	memorySnapshotForPeer(int, map[string]uint64) (memory.Snapshot, error)
	memorySnapshotPageForPeer(
		int, map[string]uint64, map[string]uint64, map[string]uint64, int64, int,
	) (memory.Snapshot, map[string]uint64, map[string]uint64, bool, error)
}

type taskHistoryClient interface {
	// Do sends a task-history synchronization request to a peer.
	//
	// Parameters: request (*http.Request) is the outbound synchronization
	// request.
	// Returns: the response, or a transport error.
	//
	// References: [request paths](../../docs/architecture.md#request-paths),
	// [task_history_sync_test.go](task_history_sync_test.go).
	Do(*http.Request) (*http.Response, error)
}

type syncerComponent struct {
	registry *cluster.Registry
	tasks    *taskmgr.Manager
	client   taskHistoryClient
	memory   memory.Store
	isLeader func() bool
	// runRecovery is bound to the root lifecycle before the component is published.
	runRecovery func(func(context.Context))

	// syncing prevents overlapping history passes without holding a lock during peer I/O.
	syncing atomic.Bool
	// recoveryOnce ensures initial task-history recovery is launched only once.
	recoveryOnce sync.Once
	maxBytes     int64
}

func newSyncerComponent(registry *cluster.Registry, tasks *taskmgr.Manager, client taskHistoryClient, store memory.Store, isLeader func() bool, recoveryRunner ...func(func(context.Context))) *syncerComponent {
	syncer := &syncerComponent{
		registry: registry, tasks: tasks, client: client, memory: store,
		isLeader: isLeader, maxBytes: maxReplicatedTaskHistoryBytes,
	}
	if len(recoveryRunner) != 0 {
		syncer.runRecovery = recoveryRunner[0]
	}
	return syncer
}

func (s *syncerComponent) shouldSync() bool {
	return s.isLeader == nil || s.isLeader()
}

func (s *syncerComponent) mergeMemorySnapshot(snapshot memory.Snapshot, source string) error {
	if s.memory == nil {
		return nil
	}
	return s.memory.MergeSnapshotFrom(snapshot, source)
}

func (s *syncerComponent) memorySnapshotForPeer(version int, watermarks map[string]uint64) (memory.Snapshot, error) {
	if s.memory == nil {
		return memory.Snapshot{SyncVersion: memory.SyncProtocolVersion}, nil
	}
	return memory.LoadSnapshotForPeer(s.memory, version, watermarks)
}

func (s *syncerComponent) memorySnapshotPageForPeer(
	version int,
	watermarks, cursor, upper map[string]uint64,
	maxBytes int64,
	envelopeBytes int,
) (memory.Snapshot, map[string]uint64, map[string]uint64, bool, error) {
	if s.memory == nil {
		return memory.Snapshot{SyncVersion: memory.SyncProtocolVersion},
			cloneStringUint64Map(cursor), cloneStringUint64Map(upper), false, nil
	}
	return memory.LoadSnapshotPageForPeer(
		s.memory, version, watermarks, cursor, upper, maxBytes, envelopeBytes,
	)
}

func cloneStringUint64Map(source map[string]uint64) map[string]uint64 {
	if source == nil {
		return nil
	}
	cloned := make(map[string]uint64, len(source))
	for key, value := range source {
		cloned[key] = value
	}
	return cloned
}
