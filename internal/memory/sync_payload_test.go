package memory

import (
	"maps"
	"slices"
	"testing"
	"time"
)

// Experience fingerprint keys are persisted in the bbolt meta bucket, and
// record IDs deduplicate buffered pushes, so their bytes must not change.
func TestSyncRecordIdentityFormat(t *testing.T) {
	at := time.Date(2026, 12, 20, 1, 2, 3, 4, time.UTC)
	experience := Experience{
		ID: 7, Origin: "node-a", Sequence: 3, Kind: "result", TaskType: "code",
		Description: "fixed <tag> & \"quote\"", NodeID: "node-a", Model: "qwen3:8b",
		Success: true, DurationMs: 42, Tags: []string{"code"}, CreatedAt: at,
	}
	if got, want := string(experienceFingerprintKey(experience)),
		"imported:17e824aa27af577246fd19059fa06b6d6d6fcd3088929cd8bc974983e99b5109"; got != want {
		t.Fatalf("experience fingerprint key = %s, want %s", got, want)
	}
	legacy := Fact{Key: "legacy", Scope: "cluster", Value: "v", CreatedAt: at, UpdatedAt: at}
	got, err := syncRecordID("fact", legacy.Origin, legacy.Sequence, legacy)
	if err != nil {
		t.Fatal(err)
	}
	if want := "fact:legacy:dfc641d8292cf688aac93a52ddb406a472cee22afdbcae305bda70c5ee834eb8"; got != want {
		t.Fatalf("legacy fact record ID = %s, want %s", got, want)
	}
}

func TestPayloadExcludingKeepsUnexcludedRecordsAndUniqueIDs(t *testing.T) {
	at := time.Unix(1_700_000_000, 0).UTC()
	experience := Experience{ID: 1, Origin: "node-a", Sequence: 1, Kind: "result", Description: "same", CreatedAt: at}
	// The fingerprint ignores ID, origin and sequence, so this is the same record.
	copied := experience
	copied.ID, copied.Origin, copied.Sequence = 9, "node-b", 4
	excludedExperience := Experience{ID: 2, Origin: "node-a", Sequence: 2, Kind: "result", Description: "other", CreatedAt: at}
	excludedFact := Fact{Key: "known", Scope: "cluster", Origin: "node-a", Sequence: 3}
	legacy := Fact{Key: "legacy", Scope: "cluster", Value: "v"}
	performance := Performance{NodeID: "worker", Model: "model", Origin: "node-a", Sequence: 4}
	dialogue := DialogueRecord{ID: "dialogue", Origin: "node-a", Sequence: 5}
	snapshot := Snapshot{
		Experiences:  []Experience{experience, excludedExperience, copied},
		Facts:        []Fact{excludedFact, legacy},
		Performances: []Performance{performance},
		Dialogues:    []DialogueRecord{dialogue},
		SyncVersion:  SyncProtocolVersion,
		Watermarks:   map[string]uint64{"node-a": 5},
	}
	excludedIDs, err := RecordIDs(Snapshot{Experiences: []Experience{excludedExperience}, Facts: []Fact{excludedFact}})
	if err != nil {
		t.Fatal(err)
	}
	excluded := make(map[string]struct{})
	for _, id := range excludedIDs {
		excluded[id] = struct{}{}
	}

	got, err := PayloadExcluding(snapshot, excluded)
	if err != nil {
		t.Fatal(err)
	}
	want := Snapshot{
		Experiences:  []Experience{experience, copied},
		Facts:        []Fact{legacy},
		Performances: []Performance{performance},
		Dialogues:    []DialogueRecord{dialogue},
	}
	if !slices.EqualFunc(got.Snapshot.Experiences, want.Experiences, func(a, b Experience) bool { return a.ID == b.ID }) ||
		!slices.Equal(got.Snapshot.Facts, want.Facts) || !slices.EqualFunc(got.Snapshot.Performances, want.Performances,
		func(a, b Performance) bool { return a.Sequence == b.Sequence }) ||
		!slices.EqualFunc(got.Snapshot.Dialogues, want.Dialogues, func(a, b DialogueRecord) bool { return a.ID == b.ID }) {
		t.Fatalf("filtered snapshot = %+v, want %+v", got.Snapshot, want)
	}
	wantIDs, err := RecordIDs(want)
	if err != nil {
		t.Fatal(err)
	}
	if len(wantIDs) != 4 || !slices.Equal(got.RecordIDs, wantIDs) {
		t.Fatalf("record IDs = %v, want the 4 unique IDs %v", got.RecordIDs, wantIDs)
	}
	if got.Snapshot.SyncVersion != SyncProtocolVersion || !maps.Equal(got.Snapshot.Watermarks, snapshot.Watermarks) {
		t.Fatalf("payload header = version %d watermarks %v", got.Snapshot.SyncVersion, got.Snapshot.Watermarks)
	}
	got.Snapshot.Watermarks["node-a"] = 99
	if snapshot.Watermarks["node-a"] != 5 {
		t.Fatal("payload shares the source watermarks")
	}

	for _, id := range got.RecordIDs {
		excluded[id] = struct{}{}
	}
	empty, err := PayloadExcluding(snapshot, excluded)
	if err != nil {
		t.Fatal(err)
	}
	if len(empty.RecordIDs) != 0 || empty.Snapshot.Experiences == nil || len(empty.Snapshot.Experiences) != 0 ||
		empty.Snapshot.Facts == nil || empty.Snapshot.Performances == nil || empty.Snapshot.Dialogues == nil {
		t.Fatalf("fully excluded payload = %+v, want empty non-nil kinds", empty)
	}
}

func TestCombinePayloadsDeduplicatesRecordIDs(t *testing.T) {
	shared := Fact{Key: "shared", Scope: "cluster", Value: "same", Origin: "node-a", Sequence: 1}
	updated := Fact{Key: "shared", Scope: "cluster", Value: "updated", Origin: "node-b", Sequence: 1}
	first, err := PayloadExcluding(Snapshot{Facts: []Fact{shared}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	second, err := PayloadExcluding(Snapshot{Facts: []Fact{shared, updated}}, nil)
	if err != nil {
		t.Fatal(err)
	}

	combined, err := CombinePayloads([]Payload{first, second})
	if err != nil {
		t.Fatal(err)
	}
	if got := len(combined.Snapshot.Facts); got != 2 {
		t.Fatalf("combined facts = %d, want 2 distinct updates", got)
	}
	if got := len(combined.RecordIDs); got != 2 {
		t.Fatalf("combined RecordIDs = %d, want 2", got)
	}
}

func TestSnapshotDifferenceUsesRecordIDs(t *testing.T) {
	known := Fact{Key: "existing", Scope: "cluster", Value: "present", Origin: "node-a", Sequence: 1}
	newFact := Fact{Key: "new", Scope: "cluster", Value: "missing", Origin: "node-b", Sequence: 2}
	difference, err := SnapshotDifference(
		Snapshot{Facts: []Fact{known, newFact}, Watermarks: map[string]uint64{"node-b": 2}},
		Snapshot{Facts: []Fact{known}},
	)
	if err != nil {
		t.Fatal(err)
	}
	if len(difference.Facts) != 1 || difference.Facts[0].Key != newFact.Key {
		t.Fatalf("snapshot difference facts = %+v, want only %q", difference.Facts, newFact.Key)
	}
	if difference.Watermarks["node-b"] != 2 {
		t.Fatalf("snapshot difference watermarks = %v, want node-b at 2", difference.Watermarks)
	}
}
