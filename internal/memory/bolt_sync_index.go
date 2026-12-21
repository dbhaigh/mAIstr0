package memory

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"sort"

	bolt "go.etcd.io/bbolt"
)

const (
	syncIndexDialogue byte = iota
	syncIndexExperience
	syncIndexFact
	syncIndexPerformance
)

var syncIndexVersionKey = []byte("sync-index-version")

func syncEntityKey(kind byte, key []byte) []byte {
	result := make([]byte, 1, 2+len(key))
	result[0] = kind
	result = append(result, 0)
	result = append(result, key...)
	return result
}

func syncIndexRecordKey(origin string, sequence uint64, kind byte, key []byte) []byte {
	result := make([]byte, 0, len(origin)+1+8+1+1+len(key))
	result = append(result, origin...)
	result = append(result, 0)
	var encoded [8]byte
	binary.BigEndian.PutUint64(encoded[:], sequence)
	result = append(result, encoded[:]...)
	result = append(result, kind, 0)
	result = append(result, key...)
	return result
}

func syncIndexOriginPrefix(origin string) []byte {
	return append([]byte(origin), 0)
}

func parseSyncIndexSequence(prefix, key []byte) (uint64, byte, bool) {
	if len(key) <= len(prefix)+10 || !bytes.HasPrefix(key, prefix) {
		return 0, 0, false
	}
	offset := len(prefix)
	sequence := binary.BigEndian.Uint64(key[offset : offset+8])
	return sequence, key[offset+8], true
}

func putSyncIndexRecord(tx *bolt.Tx, kind byte, entity []byte, origin string, sequence uint64, raw []byte) error {
	if origin == "" || sequence == 0 {
		return errors.New("memory: synchronization index record requires origin and sequence")
	}
	entities := tx.Bucket(bucketSyncEntities)
	entityKey := syncEntityKey(kind, entity)
	if previous := entities.Get(entityKey); previous != nil {
		if err := tx.Bucket(bucketSyncIndex).Delete(previous); err != nil {
			return err
		}
	}
	indexKey := syncIndexRecordKey(origin, sequence, kind, entity)
	if err := tx.Bucket(bucketSyncIndex).Put(indexKey, raw); err != nil {
		return err
	}
	return entities.Put(entityKey, indexKey)
}

func deleteSyncIndexRecord(tx *bolt.Tx, kind byte, entity []byte) error {
	entities := tx.Bucket(bucketSyncEntities)
	entityKey := syncEntityKey(kind, entity)
	indexKey := entities.Get(entityKey)
	if indexKey == nil {
		return nil
	}
	if err := tx.Bucket(bucketSyncIndex).Delete(indexKey); err != nil {
		return err
	}
	return entities.Delete(entityKey)
}

func (s *boltStore) ensureSyncIndex() error {
	return s.db.Update(func(tx *bolt.Tx) error {
		meta := tx.Bucket(bucketMeta)
		if bytes.Equal(meta.Get(syncIndexVersionKey), []byte{1}) {
			return nil
		}
		index := tx.Bucket(bucketSyncIndex)
		entities := tx.Bucket(bucketSyncEntities)
		for cursor := index.Cursor(); ; {
			key, _ := cursor.First()
			if key == nil {
				break
			}
			if err := cursor.Delete(); err != nil {
				return err
			}
		}
		for cursor := entities.Cursor(); ; {
			key, _ := cursor.First()
			if key == nil {
				break
			}
			if err := cursor.Delete(); err != nil {
				return err
			}
		}
		if err := indexBucketRecords(tx, bucketExperiences, syncIndexExperience, func(raw []byte) (Experience, []byte, error) {
			var record Experience
			err := json.Unmarshal(raw, &record)
			return record, itob(record.ID), err
		}); err != nil {
			return err
		}
		if err := indexBucketRecords(tx, bucketFacts, syncIndexFact, func(raw []byte) (Fact, []byte, error) {
			var record Fact
			err := json.Unmarshal(raw, &record)
			return record, []byte(record.Scope + "|" + record.Key), err
		}); err != nil {
			return err
		}
		if err := indexBucketRecords(tx, bucketPerf, syncIndexPerformance, func(raw []byte) (Performance, []byte, error) {
			var record Performance
			err := json.Unmarshal(raw, &record)
			return record, []byte(perfKey(record.NodeID, record.Model, record.TaskType)), err
		}); err != nil {
			return err
		}
		if err := indexBucketRecords(tx, bucketDialogues, syncIndexDialogue, func(raw []byte) (DialogueRecord, []byte, error) {
			var record DialogueRecord
			err := json.Unmarshal(raw, &record)
			return record, []byte(record.ID), err
		}); err != nil {
			return err
		}
		return meta.Put(syncIndexVersionKey, []byte{1})
	})
}

func indexBucketRecords[T any](
	tx *bolt.Tx,
	bucketName []byte,
	kind byte,
	decode func([]byte) (T, []byte, error),
) error {
	return tx.Bucket(bucketName).ForEach(func(_, raw []byte) error {
		record, entity, err := decode(raw)
		if err != nil {
			return err
		}
		origin, sequence := recordMetadata(&record)
		return putSyncIndexRecord(tx, kind, entity, origin, sequence, raw)
	})
}

func (s *boltStore) loadPageSnapshot(
	peerVersion int,
	peerWatermarks, cursor, upper map[string]uint64,
	maxBytes int64,
	envelopeBytes int,
) (Snapshot, map[string]uint64, map[string]uint64, bool, error) {
	localUpper := s.Watermarks()
	if upper == nil {
		upper = cloneWatermarks(localUpper)
	} else {
		for origin, sequence := range upper {
			if sequence > localUpper[origin] {
				return Snapshot{}, nil, nil, false, errors.New("memory: sync page upper bound exceeds published watermarks")
			}
		}
	}
	if cursor == nil {
		cursor = make(map[string]uint64)
		fullSnapshot := !SupportsIncrementalSync(peerVersion)
		for origin, sequence := range peerWatermarks {
			if sequence > localUpper[origin] {
				fullSnapshot = true
				break
			}
		}
		if !fullSnapshot {
			for origin, sequence := range peerWatermarks {
				cursor[origin] = sequence
			}
		}
	}
	nextCursor := cloneWatermarks(cursor)
	page := Snapshot{
		Experiences: make([]Experience, 0), Facts: make([]Fact, 0),
		Performances: make([]Performance, 0), Dialogues: make([]DialogueRecord, 0),
		SyncVersion: SyncProtocolVersion,
	}
	baseEnvelope := page
	baseEnvelope.Watermarks = cloneWatermarks(upper)
	base, err := json.Marshal(baseEnvelope)
	if err != nil {
		return Snapshot{}, nil, nil, false, err
	}
	used := int64(len(base) + envelopeBytes)
	origins := make([]string, 0, len(upper))
	for origin := range upper {
		origins = append(origins, origin)
	}
	sort.Strings(origins)
	more := false
	err = s.db.View(func(tx *bolt.Tx) error {
		index := tx.Bucket(bucketSyncIndex)
	outer:
		for _, origin := range origins {
			originUpper := upper[origin]
			startSequence := nextCursor[origin] + 1
			prefix := syncIndexOriginPrefix(origin)
			cursorStart := syncIndexRecordKey(origin, startSequence, 0, nil)
			indexCursor := index.Cursor()
			for key, raw := indexCursor.Seek(cursorStart); key != nil && bytes.HasPrefix(key, prefix); key, raw = indexCursor.Next() {
				sequence, kind, ok := parseSyncIndexSequence(prefix, key)
				if !ok || sequence <= nextCursor[origin] {
					continue
				}
				if sequence > originUpper {
					break
				}
				recordSize := int64(len(raw) + 1)
				if used+recordSize > maxBytes {
					if len(page.Experiences)+len(page.Facts)+len(page.Performances)+len(page.Dialogues) == 0 {
						return fmt.Errorf("%w: sync record from %q exceeds %d bytes",
							ErrSyncRecordTooLarge, origin, maxBytes)
					}
					more = true
					break outer
				}
				switch kind {
				case syncIndexExperience:
					var record Experience
					if err := json.Unmarshal(raw, &record); err != nil {
						return err
					}
					page.Experiences = append(page.Experiences, record)
				case syncIndexFact:
					var record Fact
					if err := json.Unmarshal(raw, &record); err != nil {
						return err
					}
					page.Facts = append(page.Facts, record)
				case syncIndexPerformance:
					var record Performance
					if err := json.Unmarshal(raw, &record); err != nil {
						return err
					}
					page.Performances = append(page.Performances, record)
				case syncIndexDialogue:
					var record DialogueRecord
					if err := json.Unmarshal(raw, &record); err != nil {
						return err
					}
					page.Dialogues = append(page.Dialogues, record)
				default:
					return fmt.Errorf("memory: invalid synchronization index record kind %d", kind)
				}
				used += recordSize
				nextCursor[origin] = sequence
			}
		}
		return nil
	})
	if err != nil {
		return Snapshot{}, nil, nil, false, err
	}
	if !more {
		page.Watermarks = cloneWatermarks(upper)
	}
	return page, nextCursor, upper, more, nil
}
