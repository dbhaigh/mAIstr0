package memory

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/maistr0/maistr0/internal/logging"
	"github.com/maistr0/maistr0/internal/syncinterval"
	bolt "go.etcd.io/bbolt"
	"sort"
	"strings"
	"time"
)

// Snapshot logs read and decode failures and returns an empty snapshot.
// Synchronization paths use loadSnapshot through LoadSnapshotForPeer so a
// failed read is not mistaken for a store with no changes.
func (s *boltStore) Snapshot() Snapshot {
	snapshot, err := s.loadSnapshot()
	if err != nil {
		logging.Errorf("memory", "memory: create snapshot: %v", errors.Unwrap(err))
		return Snapshot{SyncVersion: SyncProtocolVersion}
	}
	return snapshot
}

func (s *boltStore) loadSnapshot() (Snapshot, error) {
	s.mu.RLock()
	generation := s.snapshotCacheGeneration
	if s.snapshotCacheValid {
		cached := cloneSnapshot(s.snapshotCache)
		s.mu.RUnlock()
		return cached, nil
	}
	s.mu.RUnlock()

	snapshot := Snapshot{SyncVersion: SyncProtocolVersion}
	err := s.db.View(func(tx *bolt.Tx) error {
		experiences := tx.Bucket(bucketExperiences)
		cursor := experiences.Cursor()
		for key, value := cursor.Last(); key != nil; key, value = cursor.Prev() {
			var experience Experience
			if err := json.Unmarshal(value, &experience); err != nil {
				return fmt.Errorf("memory: decode experience %s: %w", key, err)
			}
			snapshot.Experiences = append(snapshot.Experiences, experience)
		}
		if err := tx.Bucket(bucketFacts).ForEach(func(_, value []byte) error {
			var fact Fact
			if err := json.Unmarshal(value, &fact); err != nil {
				return fmt.Errorf("memory: decode fact: %w", err)
			}
			snapshot.Facts = append(snapshot.Facts, fact)
			return nil
		}); err != nil {
			return err
		}
		if err := tx.Bucket(bucketPerf).ForEach(func(_, value []byte) error {
			var performance Performance
			if err := json.Unmarshal(value, &performance); err != nil {
				return fmt.Errorf("memory: decode performance: %w", err)
			}
			snapshot.Performances = append(snapshot.Performances, performance)
			return nil
		}); err != nil {
			return err
		}
		if err := tx.Bucket(bucketDialogues).ForEach(func(_, value []byte) error {
			var dialogue DialogueRecord
			if err := json.Unmarshal(value, &dialogue); err != nil {
				return fmt.Errorf("memory: decode dialogue: %w", err)
			}
			snapshot.Dialogues = append(snapshot.Dialogues, dialogue)
			return nil
		}); err != nil {
			return err
		}
		return tx.Bucket(bucketMeta).ForEach(func(key, value []byte) error {
			if !bytes.HasPrefix(key, []byte("origin-watermark:")) {
				return nil
			}
			if len(value) != 8 {
				return fmt.Errorf("memory: invalid watermark value for %s", key)
			}
			origin := strings.TrimPrefix(string(key), "origin-watermark:")
			if snapshot.Watermarks == nil {
				snapshot.Watermarks = make(map[string]uint64)
			}
			snapshot.Watermarks[origin] = binary.BigEndian.Uint64(value)
			return nil
		})
	})
	if err != nil {
		return Snapshot{}, fmt.Errorf("memory: create snapshot: %w", err)
	}
	sort.Slice(snapshot.Facts, func(i, j int) bool {
		return snapshot.Facts[i].UpdatedAt.After(snapshot.Facts[j].UpdatedAt)
	})
	sort.Slice(snapshot.Performances, func(i, j int) bool {
		if snapshot.Performances[i].SuccessRate != snapshot.Performances[j].SuccessRate {
			return snapshot.Performances[i].SuccessRate > snapshot.Performances[j].SuccessRate
		}
		return snapshot.Performances[i].AvgDurationMs < snapshot.Performances[j].AvgDurationMs
	})
	sort.Slice(snapshot.Dialogues, func(i, j int) bool {
		return snapshot.Dialogues[i].UpdatedAt.After(snapshot.Dialogues[j].UpdatedAt)
	})
	if snapshotCacheable(snapshot) {
		s.mu.Lock()
		if generation == s.snapshotCacheGeneration {
			s.snapshotCache = cloneSnapshot(snapshot)
			s.snapshotCacheValid = true
		}
		s.mu.Unlock()
	}
	return snapshot, nil
}

func (s *boltStore) SnapshotSince(watermarks map[string]uint64) Snapshot {
	return snapshotSince(s.Snapshot(), watermarks)
}

// MergeSnapshot imports knowledge from another cluster member without
// duplicating records already received from that member or a peer.
func (s *boltStore) MergeSnapshot(snapshot Snapshot) error {
	return s.MergeSnapshotFrom(snapshot, legacyOrigin)
}

func (s *boltStore) MergeSnapshotFrom(snapshot Snapshot, sourceOrigin string) error {
	if sourceOrigin == "" {
		sourceOrigin = legacyOrigin
	}
	previousWatermarks := s.Watermarks()
	// Record transactions only reserve sequences; the final
	// transaction publishes them with the snapshot and peer watermarks.
	pending := make(pendingWatermarks)
	experiences, facts := snapshot.Experiences, snapshot.Facts
	var insertedExperiences []Experience
	var legacySequences map[string]uint64
	if err := s.mergeInTransactions(len(experiences)+len(facts), func(tx *bolt.Tx, index int) (int, error) {
		if index >= len(experiences) {
			return mergeFactTx(tx, facts[index-len(experiences)], sourceOrigin, pending)
		}
		experience := experiences[index]
		if (experience.Origin == "" || experience.Sequence == 0) && legacySequences == nil {
			var err error
			legacySequences, err = unpublishedExperienceSequences(tx, sourceOrigin)
			if err != nil {
				return 0, err
			}
		}
		inserted, written, err := mergeExperienceTx(tx, experience, sourceOrigin, pending, legacySequences)
		if written > 0 {
			insertedExperiences = append(insertedExperiences, inserted)
		}
		return written, err
	}, nil, func() {
		s.invalidateWatermarksCache()
		for _, experience := range insertedExperiences {
			s.cacheRecentExperience(experience)
		}
		insertedExperiences = insertedExperiences[:0]
	}); err != nil {
		return err
	}
	if err := s.mergePerformancesFrom(snapshot.Performances, sourceOrigin, pending); err != nil {
		return err
	}
	var peerWatermarks map[string]uint64
	if err := s.mergeInTransactions(len(snapshot.Dialogues), func(tx *bolt.Tx, index int) (int, error) {
		return mergeDialogueTx(tx, snapshot.Dialogues[index], sourceOrigin, s.owner, pending)
	}, func(tx *bolt.Tx) error {
		if err := pending.publish(tx); err != nil {
			return err
		}
		if err := updateSnapshotWatermarks(tx, snapshot.Watermarks); err != nil {
			return err
		}
		var err error
		peerWatermarks, err = mergePeerWatermarksTx(tx, sourceOrigin, snapshot.Watermarks)
		return err
	}, s.invalidateWatermarksCache); err != nil {
		return err
	}
	s.cachePeerWatermarks(sourceOrigin, peerWatermarks)
	if syncinterval.WatermarksAdvanced(previousWatermarks, s.Watermarks()) {
		s.changes.Notify()
	}
	return nil
}

// maxMergeTxBytes bounds the record bytes one snapshot-merge transaction
// writes. Whenever a commit grows the memory map, bbolt copies every node the
// transaction has dirtied, so merging a large snapshot in one transaction
// spends most of its time and allocation repeating those copies. Bounding the
// transaction is safe because watermarks are published only by the final one.
// Measured at 10K and 100K records, 2 MiB used less memory than 4 MiB at equal
// or better latency; 1 MiB was slower at 100K because it commits more often.
const maxMergeTxBytes = 2 << 20

// mergeInTransactions calls merge for indexes [0, count) in transactions that
// write at most about maxMergeTxBytes each; merge returns the bytes it wrote.
// finish, when set, runs in the last transaction, which is opened even when
// count is zero. committed, when set, runs after each commit.
func (s *boltStore) mergeInTransactions(count int, merge func(*bolt.Tx, int) (int, error), finish func(*bolt.Tx) error, committed func()) error {
	if count == 0 && finish == nil {
		return nil
	}
	next := 0
	for {
		if err := s.db.Update(func(tx *bolt.Tx) error {
			for written := 0; next < count && written < maxMergeTxBytes; next++ {
				size, err := merge(tx, next)
				if err != nil {
					return err
				}
				written += size
			}
			if next == count && finish != nil {
				return finish(tx)
			}
			return nil
		}); err != nil {
			return err
		}
		if committed != nil {
			committed()
		}
		if next == count {
			return nil
		}
	}
}

func mergeFactTx(tx *bolt.Tx, incoming Fact, sourceOrigin string, pending pendingWatermarks) (int, error) {
	if incoming.Key == "" {
		return 0, errFactKeyRequired
	}
	if incoming.Scope == "" {
		incoming.Scope = "cluster"
	}
	if incoming.UpdatedAt.IsZero() {
		incoming.UpdatedAt = incoming.CreatedAt
	}
	if incoming.UpdatedAt.IsZero() {
		incoming.UpdatedAt = time.Now()
	}
	if incoming.CreatedAt.IsZero() || incoming.UpdatedAt.Before(incoming.CreatedAt) {
		incoming.CreatedAt = incoming.UpdatedAt
	}

	b := tx.Bucket(bucketFacts)
	key := []byte(incoming.Scope + "|" + incoming.Key)
	if err := pending.reserve(tx, incoming.Origin, incoming.Sequence); err != nil {
		return 0, err
	}
	if raw := b.Get(key); raw != nil {
		var current Fact
		if err := json.Unmarshal(raw, &current); err != nil {
			return 0, err
		}
		if incoming.UpdatedAt.Before(current.UpdatedAt) ||
			(incoming.UpdatedAt.Equal(current.UpdatedAt) && !factWinsTie(incoming, current)) {
			if (incoming.Origin == "" || incoming.Sequence == 0) && current.Origin == sourceOrigin &&
				incoming.UpdatedAt.Equal(current.UpdatedAt) && incoming.Source == current.Source && incoming.Value == current.Value {
				pending.replay(current.Origin, current.Sequence)
			}
			return 0, nil
		}
		if current.CreatedAt.Before(incoming.CreatedAt) {
			incoming.CreatedAt = current.CreatedAt
		}
		if current.Hits > incoming.Hits {
			incoming.Hits = current.Hits
		}
	}
	if incoming.Origin == "" || incoming.Sequence == 0 {
		sequence, err := pending.next(tx, sourceOrigin)
		if err != nil {
			return 0, err
		}
		incoming.Origin, incoming.Sequence = sourceOrigin, sequence
	}
	buf, err := json.Marshal(incoming)
	if err != nil {
		return 0, err
	}
	if err := b.Put(key, buf); err != nil {
		return 0, err
	}
	return len(buf), putSyncIndexRecord(tx, syncIndexFact, key, incoming.Origin, incoming.Sequence, buf)
}

func factWinsTie(incoming, current Fact) bool {
	if incoming.Source != current.Source {
		return incoming.Source < current.Source
	}
	return incoming.Value > current.Value
}

func experienceFingerprint(e Experience) []byte {
	e.ID = 0
	e.Origin = ""
	e.Sequence = 0
	fingerprint, err := json.Marshal(e)
	if err != nil {
		return []byte(fmt.Sprintf("experience|%s|%s|%s", e.CreatedAt.UTC().Format(time.RFC3339Nano), e.NodeID, e.Model))
	}
	return fingerprint
}

// experienceFingerprintID is an experience's content-addressed record ID. It
// is also the experience's bbolt meta-bucket key, so its bytes are a storage
// format.
func experienceFingerprintID(e Experience) string {
	sum := sha256.Sum256(experienceFingerprint(e))
	var digits [2 * sha256.Size]byte
	hex.Encode(digits[:], sum[:])
	return "imported:" + string(digits[:])
}

func experienceFingerprintKey(e Experience) []byte {
	return []byte(experienceFingerprintID(e))
}

func (s *boltStore) ensureExperienceFingerprintIndex() error {
	return s.db.Update(func(tx *bolt.Tx) error {
		meta := tx.Bucket(bucketMeta)
		if meta.Get(experienceFingerprintIndexKey) != nil {
			return nil
		}
		experiences := tx.Bucket(bucketExperiences)
		if err := experiences.ForEach(func(_, value []byte) error {
			var experience Experience
			if err := json.Unmarshal(value, &experience); err != nil {
				return err
			}
			return meta.Put(experienceFingerprintKey(experience), []byte{1})
		}); err != nil {
			return err
		}
		return meta.Put(experienceFingerprintIndexKey, []byte{1})
	})
}

// The fingerprint bucket stores only presence. For a legacy retry, recover
// assigned sequences from the unpublished tail of the existing sync index
// once, rather than scanning the whole history or changing the stored keys.
func unpublishedExperienceSequences(tx *bolt.Tx, origin string) (map[string]uint64, error) {
	sequences := make(map[string]uint64)
	published := watermarkValue(tx.Bucket(bucketMeta), origin)
	prefix := syncIndexOriginPrefix(origin)
	cursor := tx.Bucket(bucketSyncIndex).Cursor()
	start := syncIndexRecordKey(origin, published+1, 0, nil)
	for key, raw := cursor.Seek(start); key != nil && bytes.HasPrefix(key, prefix); key, raw = cursor.Next() {
		sequence, kind, ok := parseSyncIndexSequence(prefix, key)
		if !ok || kind != syncIndexExperience || sequence <= published {
			continue
		}
		var e Experience
		if err := json.Unmarshal(raw, &e); err != nil {
			return nil, fmt.Errorf("memory: decode unpublished experience: %w", err)
		}
		id := experienceFingerprintID(e)
		// Imports missing a timestamp are fingerprinted before assigning it.
		if tx.Bucket(bucketMeta).Get([]byte(id)) == nil {
			e.CreatedAt = time.Time{}
			id = experienceFingerprintID(e)
		}
		sequences[id] = sequence
	}
	return sequences, nil
}

func mergeExperienceTx(tx *bolt.Tx, e Experience, sourceOrigin string, pending pendingWatermarks, legacySequences map[string]uint64) (Experience, int, error) {
	key := experienceFingerprintKey(e)
	meta := tx.Bucket(bucketMeta)
	if err := pending.reserve(tx, e.Origin, e.Sequence); err != nil {
		return Experience{}, 0, err
	}
	if meta.Get(key) != nil {
		if e.Origin == "" || e.Sequence == 0 {
			pending.replay(sourceOrigin, legacySequences[string(key)])
		}
		return Experience{}, 0, nil
	}
	if e.Origin == "" || e.Sequence == 0 {
		sequence, err := pending.next(tx, sourceOrigin)
		if err != nil {
			return Experience{}, 0, err
		}
		e.Origin, e.Sequence = sourceOrigin, sequence
	}
	b := tx.Bucket(bucketExperiences)
	id, err := b.NextSequence()
	if err != nil {
		return Experience{}, 0, err
	}
	e.ID = id
	if e.CreatedAt.IsZero() {
		e.CreatedAt = time.Now()
	}
	buf, err := json.Marshal(e)
	if err != nil {
		return Experience{}, 0, err
	}
	if err := b.Put(itob(id), buf); err != nil {
		return Experience{}, 0, err
	}
	if err := meta.Put(key, []byte{1}); err != nil {
		return Experience{}, 0, err
	}
	if err := putSyncIndexRecord(tx, syncIndexExperience, itob(id), e.Origin, e.Sequence, buf); err != nil {
		return Experience{}, 0, err
	}
	return e, len(buf), nil
}

func mergeDialogueTx(tx *bolt.Tx, incoming DialogueRecord, sourceOrigin, owner string, pending pendingWatermarks) (int, error) {
	if incoming.ID == "" {
		return 0, nil
	}
	b := tx.Bucket(bucketDialogues)
	if err := pending.reserve(tx, incoming.Origin, incoming.Sequence); err != nil {
		return 0, err
	}
	var current DialogueRecord
	raw := b.Get([]byte(incoming.ID))
	changed := raw == nil
	if raw != nil {
		if err := json.Unmarshal(raw, &current); err != nil {
			// A stored record that no longer decodes is corrupt; the
			// incoming record replaces it rather than silently merging
			// into a zero-valued struct that would lose its turns.
			current = DialogueRecord{}
			changed = true
		}
	}
	if current.ID == "" {
		current = incoming
		changed = true
	} else {
		for _, turn := range incoming.Turns {
			found := false
			for _, existing := range current.Turns {
				if existing.At.Equal(turn.At) && existing.Speaker == turn.Speaker && existing.Content == turn.Content {
					found = true
					break
				}
			}
			if !found {
				current.Turns = append(current.Turns, turn)
				changed = true
			}
		}
		for _, p := range incoming.Participants {
			if !contains(current.Participants, p) {
				current.Participants = append(current.Participants, p)
				changed = true
			}
		}
		if current.Topic == "" {
			current.Topic = incoming.Topic
			changed = changed || current.Topic != ""
		}
		if incoming.UpdatedAt.After(current.UpdatedAt) {
			current.UpdatedAt = incoming.UpdatedAt
			changed = true
		}
		if changed {
			sequence, err := pending.next(tx, owner)
			if err != nil {
				return 0, err
			}
			current.Origin, current.Sequence = owner, sequence
		}
	}
	if current.Origin == "" || current.Sequence == 0 {
		sequence, err := pending.next(tx, sourceOrigin)
		if err != nil {
			return 0, err
		}
		current.Origin, current.Sequence = sourceOrigin, sequence
		changed = true
	}
	if !changed {
		if current.Origin == owner || (current.Origin == sourceOrigin && (incoming.Origin == "" || incoming.Sequence == 0)) {
			pending.replay(current.Origin, current.Sequence)
		}
		return 0, nil
	}
	buf, err := json.Marshal(current)
	if err != nil {
		return 0, err
	}
	recordKey := []byte(current.ID)
	if err := b.Put(recordKey, buf); err != nil {
		return 0, err
	}
	return len(buf), putSyncIndexRecord(tx, syncIndexDialogue, recordKey, current.Origin, current.Sequence, buf)
}

// Open creates or opens the memory database at path. The parent directory
// is created if needed. owner identifies the writing process (node ID or
// orchestrator ID) so records can be attributed when stores are merged.
