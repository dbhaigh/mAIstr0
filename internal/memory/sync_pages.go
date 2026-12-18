package memory

import (
	"encoding/json"
	"fmt"
	"math"
	"strconv"

	"github.com/maistr0/maistr0/internal/syncpage"
)

var snapshotKeys = syncpage.KeyFuncs[any]{Compare: compareSnapshotKeys, Format: formatSnapshotKey}

func PageSnapshot(snapshot Snapshot, cursor, upper map[string]uint64, maxBytes int64, envelopeBytes int) (Snapshot, map[string]uint64, bool, error) {
	records := snapshotPageRecords(snapshot, cursor, upper)
	baseBytes, err := snapshotPageBaseBytes(upper, envelopeBytes)
	if err != nil {
		return Snapshot{}, nil, false, err
	}
	values, nextCursor, more, err := syncpage.NextWithKeySizeInPlace(
		records, cursor, upper, maxBytes, baseBytes, newJSONSizeEncoder().Size, snapshotKeys,
	)
	if err != nil {
		return Snapshot{}, nil, false, err
	}
	page, err := finishSnapshotPage(values, upper, more)
	if err != nil {
		return Snapshot{}, nil, false, err
	}
	return page, nextCursor, more, nil
}

// snapshotPageBaseBytes returns the encoded size of an empty page plus its envelope.
func snapshotPageBaseBytes(upper map[string]uint64, envelopeBytes int) (int, error) {
	base := Snapshot{
		Experiences: make([]Experience, 0), Facts: make([]Fact, 0),
		Performances: make([]Performance, 0), Dialogues: make([]DialogueRecord, 0),
		SyncVersion: SyncProtocolVersion, Watermarks: cloneWatermarks(upper),
	}
	baseJSON, err := json.Marshal(base)
	if err != nil {
		return 0, err
	}
	return len(baseJSON) + envelopeBytes, nil
}

func finishSnapshotPage(values []any, upper map[string]uint64, more bool) (Snapshot, error) {
	page, err := snapshotPage(values)
	if err != nil {
		return Snapshot{}, err
	}
	if !more {
		page.Watermarks = cloneWatermarks(upper)
	}
	return page, nil
}

// snapshotPageRecords returns the records a page starting at cursor can
// contain. Excluded records are ones syncpage would skip, so pages are
// unchanged while later pages sort only the records not yet sent.
func snapshotPageRecords(snapshot Snapshot, cursor, upper map[string]uint64) []syncpage.Record[any] {
	window := pageWindow{cursor: cursor, upper: upper}
	total := len(snapshot.Experiences) + len(snapshot.Facts) + len(snapshot.Performances) + len(snapshot.Dialogues)
	records := make([]syncpage.Record[any], 0, estimateSnapshotDelta(upper, cursor, total))
	records = appendPageRecords(records, snapshot.Experiences, &window, experienceMetadata)
	records = appendPageRecords(records, snapshot.Facts, &window, factMetadata)
	records = appendPageRecords(records, snapshot.Performances, &window, performanceMetadata)
	return appendPageRecords(records, snapshot.Dialogues, &window, dialogueMetadata)
}

func appendPageRecords[R any](records []syncpage.Record[any], values []R, window *pageWindow, metadata func(*R) (string, uint64)) []syncpage.Record[any] {
	for i := range values {
		value := &values[i]
		origin, sequence := metadata(value)
		if window.includes(origin, sequence) {
			records = append(records, syncpage.Record[any]{Value: value, Origin: origin, Sequence: sequence})
		}
	}
	return records
}

func experienceMetadata(record *Experience) (string, uint64) { return record.Origin, record.Sequence }
func factMetadata(record *Fact) (string, uint64)             { return record.Origin, record.Sequence }
func performanceMetadata(record *Performance) (string, uint64) {
	return record.Origin, record.Sequence
}
func dialogueMetadata(record *DialogueRecord) (string, uint64) { return record.Origin, record.Sequence }

// pageWindow applies syncpage's cursor and upper-bound skip rules. It caches
// the last origin's bounds because snapshot records cluster by origin.
type pageWindow struct {
	cursor, upper  map[string]uint64
	origin         string
	after, through uint64
}

func (w *pageWindow) includes(origin string, sequence uint64) bool {
	if origin == "" || sequence == 0 {
		// syncpage numbers legacy records across the complete legacy set.
		return true
	}
	if origin != w.origin {
		w.origin, w.after, w.through = origin, w.cursor[origin], w.upper[origin]
		if origin == "legacy" {
			// syncpage raises the legacy upper bound to cover numbered legacy records.
			w.through = math.MaxUint64
		}
	}
	return sequence > w.after && sequence <= w.through
}

// snapshotPage copies paged records into exactly sized, non-nil slices so empty
// record kinds still encode as [].
func snapshotPage(values []any) (Snapshot, error) {
	var experiences, facts, performances, dialogues int
	for _, value := range values {
		switch value.(type) {
		case *Experience:
			experiences++
		case *Fact:
			facts++
		case *Performance:
			performances++
		case *DialogueRecord:
			dialogues++
		default:
			return Snapshot{}, fmt.Errorf("memory: unsupported sync record type %T", value)
		}
	}
	page := Snapshot{
		Experiences: make([]Experience, 0, experiences), Facts: make([]Fact, 0, facts),
		Performances: make([]Performance, 0, performances), Dialogues: make([]DialogueRecord, 0, dialogues),
		SyncVersion: SyncProtocolVersion,
	}
	for _, value := range values {
		switch record := value.(type) {
		case *Experience:
			page.Experiences = append(page.Experiences, *record)
		case *Fact:
			page.Facts = append(page.Facts, *record)
		case *Performance:
			page.Performances = append(page.Performances, *record)
		case *DialogueRecord:
			page.Dialogues = append(page.Dialogues, *record)
		}
	}
	return page, nil
}

type jsonSizeEncoder struct {
	encoder *json.Encoder
	writer  *jsonSizeWriter
}

type jsonSizeWriter struct {
	bytes int
}

func newJSONSizeEncoder() *jsonSizeEncoder {
	writer := &jsonSizeWriter{}
	return &jsonSizeEncoder{encoder: json.NewEncoder(writer), writer: writer}
}

func (e *jsonSizeEncoder) Size(value any) (int, error) {
	e.writer.bytes = 0
	if err := e.encoder.Encode(value); err != nil {
		return 0, err
	}
	// Encoder.Encode adds a newline; page sizing uses json.Marshal's length.
	return e.writer.bytes - 1, nil
}

func (w *jsonSizeWriter) Write(data []byte) (int, error) {
	w.bytes += len(data)
	return len(data), nil
}

// Kind values follow the lexical order of the prefixes used in memory sort keys.
const (
	snapshotKeyDialogue = iota
	snapshotKeyExperience
	snapshotKeyFact
	snapshotKeyPerformance
)

type snapshotSortKey struct {
	kind      int
	number    uint64
	parts     [5]string
	partCount int
}

func compareSnapshotKeys(left, right any) int {
	leftKey, rightKey := snapshotSortKeyFor(left), snapshotSortKeyFor(right)
	if leftKey.kind < rightKey.kind {
		return -1
	}
	if leftKey.kind > rightKey.kind {
		return 1
	}
	if leftKey.kind == snapshotKeyExperience {
		if leftKey.number < rightKey.number {
			return -1
		}
		if leftKey.number > rightKey.number {
			return 1
		}
		return 0
	}
	return compareSnapshotKeyParts(leftKey, rightKey)
}

func snapshotSortKeyFor(value any) snapshotSortKey {
	switch record := value.(type) {
	case *DialogueRecord:
		return snapshotSortKey{kind: snapshotKeyDialogue, parts: [5]string{record.ID}, partCount: 1}
	case *Experience:
		return snapshotSortKey{kind: snapshotKeyExperience, number: record.ID}
	case *Fact:
		return snapshotSortKey{kind: snapshotKeyFact, parts: [5]string{record.Scope, "\x00", record.Key}, partCount: 3}
	case *Performance:
		return snapshotSortKey{kind: snapshotKeyPerformance, parts: [5]string{
			record.NodeID, "\x00", record.Model, "\x00", record.TaskType,
		}, partCount: 5}
	default:
		return snapshotSortKey{kind: 255, parts: [5]string{fmt.Sprintf("%T", value)}, partCount: 1}
	}
}

func compareSnapshotKeyParts(left, right snapshotSortKey) int {
	leftPart, rightPart := 0, 0
	leftOffset, rightOffset := 0, 0
	for {
		for leftPart < left.partCount && leftOffset == len(left.parts[leftPart]) {
			leftPart++
			leftOffset = 0
		}
		for rightPart < right.partCount && rightOffset == len(right.parts[rightPart]) {
			rightPart++
			rightOffset = 0
		}
		if leftPart == left.partCount {
			if rightPart == right.partCount {
				return 0
			}
			return -1
		}
		if rightPart == right.partCount {
			return 1
		}
		leftByte, rightByte := left.parts[leftPart][leftOffset], right.parts[rightPart][rightOffset]
		if leftByte < rightByte {
			return -1
		}
		if leftByte > rightByte {
			return 1
		}
		leftOffset++
		rightOffset++
	}
}

func formatSnapshotKey(value any) string {
	switch record := value.(type) {
	case *DialogueRecord:
		return "dialogue:" + record.ID
	case *Experience:
		return experiencePageKey(record.ID)
	case *Fact:
		return "fact:" + record.Scope + "\x00" + record.Key
	case *Performance:
		return "performance:" + record.NodeID + "\x00" + record.Model + "\x00" + record.TaskType
	default:
		return fmt.Sprintf("unsupported sync record type %T", value)
	}
}

func experiencePageKey(id uint64) string {
	const prefix = "experience:"
	var digits [20]byte
	number := strconv.AppendUint(digits[:0], id, 10)
	var key [len(prefix) + 20]byte
	copy(key[:], prefix)
	padding := 20 - len(number)
	for i := 0; i < padding; i++ {
		key[len(prefix)+i] = '0'
	}
	copy(key[len(prefix)+padding:], number)
	return string(key[:])
}

// SplitSnapshot returns the pages PageSnapshot produces from an empty cursor,
// sorting the snapshot's records once instead of once per page.
func SplitSnapshot(snapshot Snapshot, maxBytes int64, envelopeBytes int) ([]Snapshot, error) {
	upper := cloneWatermarks(snapshot.Watermarks)
	if len(upper) == 0 {
		upper = snapshotWatermarks(snapshot)
	}
	cursor := make(map[string]uint64)
	baseBytes, err := snapshotPageBaseBytes(upper, envelopeBytes)
	if err != nil {
		return nil, err
	}
	pager, err := syncpage.NewPager(
		snapshotPageRecords(snapshot, cursor, upper), cursor, upper, maxBytes, baseBytes,
		newJSONSizeEncoder().Size, snapshotKeys,
	)
	if err != nil {
		return nil, err
	}
	pages := make([]Snapshot, 0, 1)
	for {
		values, more, err := pager.Next()
		if err != nil {
			return nil, err
		}
		page, err := finishSnapshotPage(values, upper, more)
		if err != nil {
			return nil, err
		}
		pages = append(pages, page)
		if !more {
			return pages, nil
		}
		if len(values) == 0 {
			return nil, fmt.Errorf("memory: sync pagination made no progress")
		}
	}
}

func snapshotWatermarks(snapshot Snapshot) map[string]uint64 {
	watermarks := make(map[string]uint64)
	add := func(origin string, sequence uint64) {
		if origin != "" && sequence > watermarks[origin] {
			watermarks[origin] = sequence
		}
	}
	for _, record := range snapshot.Experiences {
		add(record.Origin, record.Sequence)
	}
	for _, record := range snapshot.Facts {
		add(record.Origin, record.Sequence)
	}
	for _, record := range snapshot.Performances {
		add(record.Origin, record.Sequence)
	}
	for _, record := range snapshot.Dialogues {
		add(record.Origin, record.Sequence)
	}
	return watermarks
}
