package syncpage

import (
	"encoding/json"
	"testing"
	"time"
)

type indentedMarshaler struct{}

func (indentedMarshaler) MarshalJSON() ([]byte, error) {
	return []byte("{\n  \"spaced\" : [ 1, 2 ]\n}"), nil
}

func TestJSONSizerMatchesMarshal(t *testing.T) {
	type record struct {
		Text   string            `json:"text"`
		Raw    json.RawMessage   `json:"raw,omitempty"`
		Custom indentedMarshaler `json:"custom"`
		Labels map[string]string `json:"labels,omitempty"`
		At     time.Time         `json:"at"`
		Empty  []int             `json:"empty"`
	}
	sizer := NewJSONSizer()
	for index, value := range []any{
		&record{Text: "<>&\"\u2028\u2029\n", Raw: json.RawMessage(`{ "nested" : "<>&" }`)},
		record{Labels: map[string]string{"b": "2", "a": "1"}, At: time.Date(2026, 1, 2, 3, 4, 5, 6, time.UTC), Empty: []int{}},
		[]string{"plain", ""},
		nil,
	} {
		encoded, err := json.Marshal(value)
		if err != nil {
			t.Fatalf("marshal value %d: %v", index, err)
		}
		got, err := sizer.Size(value)
		if err != nil {
			t.Fatalf("measure value %d: %v", index, err)
		}
		if got != len(encoded) {
			t.Fatalf("measured value %d as %d bytes, json.Marshal encoded %d", index, got, len(encoded))
		}
	}
	if _, err := sizer.Size(func() {}); err == nil {
		t.Fatal("expected an unsupported value to fail")
	}
}
