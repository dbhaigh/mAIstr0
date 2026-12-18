package syncpage

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"reflect"
	"strings"
	"testing"
)

type pageValue struct {
	key, body string
}

var pageValueKeys = KeyFuncs[pageValue]{
	Compare: func(left, right pageValue) int { return strings.Compare(left.key, right.key) },
	Format:  func(value pageValue) string { return value.key },
}

func pageValueSize(value pageValue) (int, error) {
	if value.body == "unencodable" {
		return 0, errors.New("unencodable")
	}
	return len(value.key) + len(value.body), nil
}

// pagerRecords returns shuffled records covering per-origin windows, legacy
// numbering, an explicit legacy origin, exact duplicates, and an unknown origin.
func pagerRecords() []Record[pageValue] {
	var records []Record[pageValue]
	for sequence := uint64(1); sequence <= 40; sequence++ {
		for _, origin := range []string{"node-a", "node-b"} {
			key := fmt.Sprintf("%s-%02d", origin, sequence)
			records = append(records, Record[pageValue]{
				Value: pageValue{key, strings.Repeat("x", int(sequence%7))}, Origin: origin, Sequence: sequence,
			})
		}
	}
	for index := range 6 {
		records = append(records, Record[pageValue]{Value: pageValue{fmt.Sprintf("legacy-%d", index), "body"}})
	}
	records = append(records,
		Record[pageValue]{Value: pageValue{"explicit-legacy", "body"}, Origin: "legacy", Sequence: 3},
		Record[pageValue]{Value: pageValue{"node-a-07", "duplicate"}, Origin: "node-a", Sequence: 7},
		Record[pageValue]{Value: pageValue{"unknown", "body"}, Origin: "unknown", Sequence: 1},
	)
	rng := rand.New(rand.NewPCG(3, 5))
	rng.Shuffle(len(records), func(i, j int) { records[i], records[j] = records[j], records[i] })
	return records
}

func TestNextTracksProgressIndependentlyPerOrigin(t *testing.T) {
	records := []Record[string]{
		{Value: "b2", Origin: "node-b", Sequence: 2},
		{Value: "a2", Origin: "node-a", Sequence: 2},
		{Value: "a1", Origin: "node-a", Sequence: 1},
		{Value: "b1", Origin: "node-b", Sequence: 1},
		{Value: "a3", Origin: "node-a", Sequence: 3},
	}
	upper := map[string]uint64{"node-a": 2, "node-b": 2}
	var received []string
	var cursor map[string]uint64
	for {
		page, next, more, err := Next(records, cursor, upper, 12, 2, func(value string) ([]byte, error) {
			return json.Marshal(value)
		})
		if err != nil {
			t.Fatal(err)
		}
		received = append(received, page...)
		if !more {
			break
		}
		cursor = next
	}
	if !reflect.DeepEqual(received, []string{"a1", "a2", "b1", "b2"}) {
		t.Fatalf("received records = %v", received)
	}
}

func TestNextWithKeySizeInPlaceMatchesEncodedPaging(t *testing.T) {
	records := []Record[string]{
		{Value: "b1", Origin: "node-b", Sequence: 1},
		{Value: "legacy", Sequence: 0},
		{Value: "a1", Origin: "node-a", Sequence: 1},
		{Value: "a2", Origin: "node-a", Sequence: 2},
	}
	cursor := map[string]uint64(nil)
	upper := map[string]uint64{"node-a": 2, "node-b": 1}
	key := KeyFuncs[string]{
		Compare: func(left, right string) int {
			if left < right {
				return -1
			}
			if left > right {
				return 1
			}
			return 0
		},
		Format: func(value string) string { return value },
	}
	encode := func(value string) ([]byte, error) {
		return json.Marshal(value)
	}
	encodedSize := func(value string) (int, error) {
		encoded, err := json.Marshal(value)
		return len(encoded), err
	}

	want, wantCursor, wantMore, wantErr := NextWithKey(records, cursor, upper, 12, 2, encode, key)
	inPlaceRecords := append([]Record[string](nil), records...)
	got, gotCursor, gotMore, gotErr := NextWithKeySizeInPlace(
		inPlaceRecords, cursor, upper, 12, 2, encodedSize, key,
	)
	if gotErr != nil || wantErr != nil || gotMore != wantMore ||
		!reflect.DeepEqual(got, want) || !reflect.DeepEqual(gotCursor, wantCursor) {
		t.Fatalf("in-place page = %v, %v, %t, %v; encoded page = %v, %v, %t, %v",
			got, gotCursor, gotMore, gotErr, want, wantCursor, wantMore, wantErr)
	}
}

func TestPagerMatchesRepeatedNext(t *testing.T) {
	upper := map[string]uint64{"node-a": 36, "node-b": 40, "legacy": 2}
	for _, test := range []struct {
		name     string
		cursor   map[string]uint64
		maxBytes int64
		poison   bool
	}{
		{name: "one-page", maxBytes: 1 << 20},
		{name: "many-pages", maxBytes: 64},
		{name: "cursor", cursor: map[string]uint64{"node-a": 20, "legacy": 4}, maxBytes: 48},
		{name: "oversized", maxBytes: 20},
		{name: "encoding-error", maxBytes: 64, poison: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			records := pagerRecords()
			if test.poison {
				records = append(records, Record[pageValue]{
					Value: pageValue{"node-b-99", "unencodable"}, Origin: "node-b", Sequence: 39,
				})
			}
			var want [][]pageValue
			var wantErr error
			cursor := maps.Clone(test.cursor)
			for range 100 {
				page, next, more, err := NextWithKeySizeInPlace(
					append([]Record[pageValue](nil), records...), cursor, upper, test.maxBytes, 4, pageValueSize, pageValueKeys,
				)
				if err != nil {
					wantErr = err
					break
				}
				want = append(want, page)
				if !more {
					break
				}
				cursor = next
			}

			pager, err := NewPager(
				append([]Record[pageValue](nil), records...), maps.Clone(test.cursor), upper, test.maxBytes, 4,
				pageValueSize, pageValueKeys,
			)
			if err != nil {
				t.Fatal(err)
			}
			var got [][]pageValue
			var gotErr error
			for range 100 {
				page, more, err := pager.Next()
				if err != nil {
					gotErr = err
					break
				}
				got = append(got, page)
				if !more {
					break
				}
			}
			if fmt.Sprint(gotErr) != fmt.Sprint(wantErr) || !reflect.DeepEqual(got, want) {
				t.Fatalf("pager = %v, %v; repeated next = %v, %v", got, gotErr, want, wantErr)
			}
			if test.name == "many-pages" && len(got) < 3 {
				t.Fatalf("pages = %d, want several", len(got))
			}
		})
	}
}

func TestNextResolvesExactDuplicatesInInputOrder(t *testing.T) {
	upper := map[string]uint64{"node-a": 40, "node-b": 40}
	for _, swap := range []bool{false, true} {
		records := pagerRecords()
		var duplicates []int
		for index, record := range records {
			if record.Value.key == "node-a-07" {
				duplicates = append(duplicates, index)
			}
		}
		if swap {
			records[duplicates[0]], records[duplicates[1]] = records[duplicates[1]], records[duplicates[0]]
		}
		want := records[duplicates[0]].Value
		for _, filter := range []string{"", "node-b"} {
			t.Run(fmt.Sprintf("swap=%t/without=%q", swap, filter), func(t *testing.T) {
				// Removing other records must not change which duplicate wins.
				var candidates []Record[pageValue]
				for _, record := range records {
					if record.Origin != filter {
						candidates = append(candidates, record)
					}
				}
				page, _, _, err := NextWithKeySizeInPlace(candidates, nil, upper, 1<<20, 0, pageValueSize, pageValueKeys)
				if err != nil {
					t.Fatal(err)
				}
				for _, value := range page {
					if value.key == want.key {
						if value != want {
							t.Fatalf("duplicate %q resolved to %v, want first input %v", want.key, value, want)
						}
						return
					}
				}
				t.Fatalf("duplicate %q missing from page", want.key)
			})
		}
	}
}
