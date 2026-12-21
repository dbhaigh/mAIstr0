package syncpage

import (
	"cmp"
	"errors"
	"fmt"
	"math"
	"sort"
)

var ErrRecordTooLarge = errors.New("syncpage: record exceeds page limit")

// legacyOrigin is the origin given to records without an origin or sequence.
const legacyOrigin = "legacy"

type Record[T any] struct {
	Value    T
	Origin   string
	Sequence uint64
	Key      string
	// position is the record's input index. It orders records whose keys are
	// otherwise identical, so results do not depend on the sort algorithm or on
	// records a caller filtered out before paging.
	position int
}

// Window reports whether a record can appear on a page that starts at cursor
// and is bounded by upper. It excludes only records that paging skips, so
// callers may drop the rest before paging; later pages then sort only the
// records not yet sent. It caches the last origin's bounds because records
// usually cluster by origin.
type Window struct {
	cursor, upper  map[string]uint64
	origin         string
	after, through uint64
}

func NewWindow(cursor, upper map[string]uint64) Window {
	return Window{cursor: cursor, upper: upper}
}

func (w *Window) Includes(origin string, sequence uint64) bool {
	if origin == "" || sequence == 0 {
		// Legacy records are numbered across the complete legacy set.
		return true
	}
	if origin != w.origin {
		w.origin, w.after, w.through = origin, w.cursor[origin], w.upper[origin]
		if origin == legacyOrigin {
			// Numbered legacy records raise the legacy upper bound.
			w.through = math.MaxUint64
		}
	}
	return sequence > w.after && sequence <= w.through
}

// KeyFuncs compares values by their ordering key and formats the key for errors.
type KeyFuncs[T any] struct {
	Compare func(T, T) int
	Format  func(T) string
}

func Next[T any](
	records []Record[T],
	cursor, upper map[string]uint64,
	maxBytes int64,
	baseBytes int,
	encode func(T) ([]byte, error),
) ([]T, map[string]uint64, bool, error) {
	return next(records, cursor, upper, maxBytes, baseBytes, sizeFromEncoder(encode), nil, false)
}

// NextWithKey pages records using value-based key comparison instead of stored key strings.
func NextWithKey[T any](
	records []Record[T],
	cursor, upper map[string]uint64,
	maxBytes int64,
	baseBytes int,
	encode func(T) ([]byte, error),
	key KeyFuncs[T],
) ([]T, map[string]uint64, bool, error) {
	if key.Compare == nil || key.Format == nil {
		return nil, nil, false, errors.New("syncpage: key comparison and formatting are required")
	}
	return next(records, cursor, upper, maxBytes, baseBytes, sizeFromEncoder(encode), &key, false)
}

// NextWithKeySizeInPlace uses records as scratch storage and may reorder or overwrite it.
// The caller must relinquish records after calling this function.
func NextWithKeySizeInPlace[T any](
	records []Record[T],
	cursor, upper map[string]uint64,
	maxBytes int64,
	baseBytes int,
	encodedSize func(T) (int, error),
	key KeyFuncs[T],
) ([]T, map[string]uint64, bool, error) {
	if encodedSize == nil || key.Compare == nil || key.Format == nil {
		return nil, nil, false, errors.New("syncpage: size callback, key comparison, and formatting are required")
	}
	return next(records, cursor, upper, maxBytes, baseBytes, encodedSize, &key, true)
}

func next[T any](
	records []Record[T],
	cursor, upper map[string]uint64,
	maxBytes int64,
	baseBytes int,
	encodedSize func(T) (int, error),
	key *KeyFuncs[T],
	inPlace bool,
) ([]T, map[string]uint64, bool, error) {
	eligible, legacyUpper := prepare(records, upper, key, inPlace)
	page, nextCursor, _, more, err := fill(eligible, 0, cursor, upper, legacyUpper, maxBytes, baseBytes, encodedSize, key)
	return page, nextCursor, more, err
}

// Pager pages records that it sorts once. Each Next call returns the page that
// NextWithKeySizeInPlace would return for the cursor reached by earlier pages.
type Pager[T any] struct {
	eligible    []Record[T]
	legacyUpper uint64
	cursor      map[string]uint64
	upper       map[string]uint64
	start       int
	maxBytes    int64
	baseBytes   int
	encodedSize func(T) (int, error)
	key         KeyFuncs[T]
}

// NewPager takes ownership of records, which it reorders as scratch storage.
// It retains cursor and upper, which the caller must not modify while paging.
func NewPager[T any](
	records []Record[T],
	cursor, upper map[string]uint64,
	maxBytes int64,
	baseBytes int,
	encodedSize func(T) (int, error),
	key KeyFuncs[T],
) (*Pager[T], error) {
	if encodedSize == nil || key.Compare == nil || key.Format == nil {
		return nil, errors.New("syncpage: size callback, key comparison, and formatting are required")
	}
	eligible, legacyUpper := prepare(records, upper, &key, true)
	return &Pager[T]{
		eligible: eligible, legacyUpper: legacyUpper, cursor: cursor, upper: upper,
		maxBytes: maxBytes, baseBytes: baseBytes, encodedSize: encodedSize, key: key,
	}, nil
}

// Next returns the next page and whether more pages remain.
func (p *Pager[T]) Next() ([]T, bool, error) {
	page, nextCursor, stop, more, err := fill(
		p.eligible, p.start, p.cursor, p.upper, p.legacyUpper, p.maxBytes, p.baseBytes, p.encodedSize, &p.key,
	)
	if err != nil {
		return nil, false, err
	}
	p.start, p.cursor = stop, nextCursor
	return page, more, nil
}

// prepare numbers legacy records and sorts every record into page order.
func prepare[T any](records []Record[T], upper map[string]uint64, key *KeyFuncs[T], inPlace bool) ([]Record[T], uint64) {
	var eligible []Record[T]
	if inPlace {
		eligible = records[:0]
	} else {
		eligible = make([]Record[T], 0, len(records))
	}
	legacyRecords := make([]Record[T], 0)
	for index, record := range records {
		record.position = index
		if record.Origin == "" || record.Sequence == 0 {
			legacyRecords = append(legacyRecords, record)
		} else {
			eligible = append(eligible, record)
		}
	}
	sort.Slice(legacyRecords, func(i, j int) bool {
		return compareKeys(legacyRecords[i], legacyRecords[j], key) < 0
	})
	legacyUpper := upper[legacyOrigin]
	for index, record := range legacyRecords {
		record.Origin = legacyOrigin
		record.Sequence = uint64(index + 1)
		if record.Sequence > legacyUpper {
			legacyUpper = record.Sequence
		}
		eligible = append(eligible, record)
	}
	sort.Slice(eligible, func(i, j int) bool {
		left, right := eligible[i], eligible[j]
		if left.Origin != right.Origin {
			return left.Origin < right.Origin
		}
		if left.Sequence != right.Sequence {
			return left.Sequence < right.Sequence
		}
		return compareKeys(left, right, key) < 0
	})
	return eligible, legacyUpper
}

// fill pages sorted records from start. It returns the index at which the next
// page starts; records before it are at or below the returned cursor or out of
// bounds, so a later page would skip them.
func fill[T any](
	eligible []Record[T],
	start int,
	cursor, upper map[string]uint64,
	legacyUpper uint64,
	maxBytes int64,
	baseBytes int,
	encodedSize func(T) (int, error),
	key *KeyFuncs[T],
) ([]T, map[string]uint64, int, bool, error) {
	nextCursor := make(map[string]uint64, len(cursor)+len(upper))
	for origin, sequence := range cursor {
		nextCursor[origin] = sequence
	}
	page := make([]T, 0)
	size := int64(baseBytes)
	for index := start; index < len(eligible); index++ {
		record := eligible[index]
		if record.Sequence <= nextCursor[record.Origin] {
			continue
		}
		originUpper := upper[record.Origin]
		if record.Origin == legacyOrigin {
			originUpper = legacyUpper
		}
		if record.Sequence > originUpper {
			continue
		}
		encodedBytes, err := encodedSize(record.Value)
		if err != nil {
			return nil, nil, 0, false, err
		}
		recordSize := int64(encodedBytes + 1)
		if size+recordSize > maxBytes {
			if len(page) == 0 {
				recordKey := record.Key
				if key != nil {
					recordKey = key.Format(record.Value)
				}
				return nil, nil, 0, false, fmt.Errorf("%w: sync record %q from %q exceeds %d bytes",
					ErrRecordTooLarge, recordKey, record.Origin, maxBytes)
			}
			return page, nextCursor, index, true, nil
		}
		page = append(page, record.Value)
		size += recordSize
		if record.Sequence > nextCursor[record.Origin] {
			nextCursor[record.Origin] = record.Sequence
		}
	}
	return page, nextCursor, len(eligible), false, nil
}

func sizeFromEncoder[T any](encode func(T) ([]byte, error)) func(T) (int, error) {
	return func(value T) (int, error) {
		encoded, err := encode(value)
		if err != nil {
			return 0, err
		}
		return len(encoded), nil
	}
}

func compareKeys[T any](left, right Record[T], key *KeyFuncs[T]) int {
	if key != nil {
		if order := key.Compare(left.Value, right.Value); order != 0 {
			return order
		}
	} else if left.Key < right.Key {
		return -1
	} else if left.Key > right.Key {
		return 1
	}
	return cmp.Compare(left.position, right.position)
}
