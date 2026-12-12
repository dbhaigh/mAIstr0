package memory

import (
	"bytes"
	"encoding/json"
	"testing"
)

// The fuzz seeds below mirror the wire surface of the sync payload decoders:
// the gzip/plain sync body reader, and the base64/JSON watermark header
// decoders used by the paged sync protocol.

func FuzzDecodeSyncBody(f *testing.F) {
	// Seed with realistic snapshot-shaped bodies plus hand-built gzip, plain,
	// and malformed bodies.
	snapshot := Snapshot{
		Experiences: []Experience{{ID: 1, Kind: "task", Description: "seed", Success: true, DurationMs: 5}},
		SyncVersion: SyncProtocolVersion,
		Watermarks:  map[string]uint64{"origin-a": 3},
	}
	body, err := json.Marshal(snapshot)
	if err != nil {
		f.Fatalf("marshal seed snapshot: %v", err)
	}
	f.Add("", body, SyncProtocolVersion, int64(len(body)+16))
	f.Add("gzip", body, SyncProtocolVersion, int64(len(body)+16))
	f.Add("GZIP", body, 1, int64(len(body)))
	f.Add("br", body, SyncProtocolVersion, int64(len(body)))
	f.Add("", []byte(`not json`), SyncProtocolVersion, int64(64))
	f.Fuzz(func(t *testing.T, encoding string, body []byte, version int, maxBytes int64) {
		decoded, err := DecodeSyncBody(bytes.NewReader(body), encoding, version, maxBytes)
		if err != nil {
			// Errors are expected for malformed input; the decoder must only
			// report them, never panic or exceed the limit it was given.
			return
		}
		if int64(len(decoded)) > maxBytes {
			t.Fatalf("decoded %d bytes exceeds the %d-byte limit", len(decoded), maxBytes)
		}
	})
}

func FuzzDecodeWatermarksHeader(f *testing.F) {
	f.Add(`{"origin-a":3}`)
	f.Add(`{}`)
	f.Add(`null`)
	f.Add(`{"origin-a":-1}`)
	f.Add(`not-json`)
	f.Add(``)
	f.Fuzz(func(t *testing.T, header string) {
		watermarks, err := decodeWatermarksHeader(header, "fuzz")
		if err != nil {
			return
		}
		// A successful decode must yield a non-nil map with only non-negative
		// sequences; nil or negative values would corrupt watermark advance.
		if watermarks == nil {
			t.Fatal("decodeWatermarksHeader returned a nil map without an error")
		}
		for origin, sequence := range watermarks {
			if origin == "" {
				t.Fatal("decodeWatermarksHeader accepted an empty origin key")
			}
			_ = sequence
		}
	})
}

func FuzzReadSyncHeaders(f *testing.F) {
	f.Add("3", `{"origin-a":3}`)
	f.Add("1", "")
	f.Add("abc", "")
	f.Add("", "")
	f.Fuzz(func(t *testing.T, version string, watermarks string) {
		headers := make(map[string][]string)
		if version != "" {
			headers[SyncVersionHeader] = []string{version}
		}
		if watermarks != "" {
			headers[SyncWatermarksHeader] = []string{watermarks}
		}
		_, parsedWatermarks, err := ReadSyncHeaders(headers)
		if err != nil {
			return
		}
		// Without a version header the reader reports version 0 and a nil
		// watermark map by design (the "no sync headers" path); with one it
		// must always return a non-nil map.
		if version != "" && parsedWatermarks == nil {
			t.Fatal("ReadSyncHeaders returned a nil watermark map without an error")
		}
		for origin, sequence := range parsedWatermarks {
			if origin == "" {
				t.Fatal("ReadSyncHeaders accepted an empty origin key")
			}
			_ = sequence
		}
	})
}
