package orchestrator

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
)

// The fuzz seeds below mirror request and stream bodies from
// contracts/fixtures/phase1/ so the targets start from realistic inputs.

func compatFixtureRequestBody(f *testing.F, name string) {
	f.Helper()
	raw := readCompatFixture(f, name)
	var fixture struct {
		Request struct {
			Body json.RawMessage `json:"body"`
		} `json:"request"`
	}
	if err := json.Unmarshal(raw, &fixture); err != nil {
		f.Fatalf("decode fixture %s: %v", name, err)
	}
	f.Add([]byte(fixture.Request.Body))
}

func compatFixtureStreamBody(f *testing.F, name string) {
	f.Helper()
	raw := readCompatFixture(f, name)
	var fixture struct {
		Expected struct {
			Body string `json:"body"`
		} `json:"expected_response"`
	}
	if err := json.Unmarshal(raw, &fixture); err != nil {
		f.Fatalf("decode fixture %s: %v", name, err)
	}
	f.Add([]byte(fixture.Expected.Body))
}

func readCompatFixture(f *testing.F, name string) []byte {
	f.Helper()
	path := filepath.Join("..", "..", "contracts", "fixtures", "phase1", name+".json")
	data, err := os.ReadFile(path)
	if err != nil {
		f.Fatalf("read contract fixture %s: %v", path, err)
	}
	return data
}

func TestCompatFuzzSeedFixtures(t *testing.T) {
	// Sanity-check that the fixtures the fuzz seeds depend on exist and parse.
	for _, name := range []string{
		"compat-ollama-chat", "compat-ollama-generate", "compat-anthropic-messages",
		"compat-ollama-chat-stream", "compat-anthropic-messages-stream",
	} {
		raw, err := os.ReadFile(filepath.Join("..", "..", "contracts", "fixtures", "phase1", name+".json"))
		if err != nil {
			t.Fatalf("read fixture %s: %v", name, err)
		}
		var fixture map[string]any
		if err := json.Unmarshal(raw, &fixture); err != nil {
			t.Fatalf("decode fixture %s: %v", name, err)
		}
	}
}

func FuzzDecodeCompatStreamEvent(f *testing.F) {
	compatFixtureStreamBody(f, "compat-ollama-chat-stream")
	compatFixtureStreamBody(f, "compat-anthropic-messages-stream")
	f.Add([]byte(`{"output":"hello"}`))
	f.Add([]byte(`{"error":"upstream failed"}`))
	f.Add([]byte(``))
	f.Fuzz(func(t *testing.T, payload []byte) {
		event, err := decodeCompatStreamEvent(payload)
		if err != nil {
			return
		}
		// A successfully decoded event must survive a re-marshal round trip
		// unchanged; otherwise stream writers could emit inconsistent responses
		// for the same input.
		remarshalled, err := json.Marshal(event)
		if err != nil {
			t.Fatalf("marshal decoded event: %v", err)
		}
		var round compatStreamEvent
		if err := json.Unmarshal(remarshalled, &round); err != nil {
			t.Fatalf("unmarshal re-marshalled event: %v", err)
		}
		if event != round {
			t.Fatalf("event round trip changed value: %+v vs %+v", event, round)
		}
	})
}

func FuzzCompatStreamParserWrite(f *testing.F) {
	compatFixtureStreamBody(f, "compat-ollama-chat-stream")
	compatFixtureStreamBody(f, "compat-anthropic-messages-stream")
	f.Add([]byte("data: {\"output\":\"a\"}\ndata: {\"output\":\"b\"}\n"))
	f.Add([]byte("data: {\"output\":\"partial"))
	f.Fuzz(func(t *testing.T, data []byte) {
		parser := &compatStreamParser{}
		// write and flushPending must never panic. Both may legitimately return a
		// consumer error (for example a "data:" line holding incomplete JSON,
		// or an SSE "event:" line buffered without a trailing newline), which
		// production tolerates, so only the no-panic property is asserted.
		_ = parser.write(data, func(payload []byte) error {
			_, _ = decodeCompatStreamEvent(payload)
			return nil
		})
		_ = parser.flushPending(func(payload []byte) error {
			_, _ = decodeCompatStreamEvent(payload)
			return nil
		})
	})
}

func FuzzDecodeCompatibilityPayloadOllamaChat(f *testing.F) {
	compatFixtureRequestBody(f, "compat-ollama-chat")
	f.Add([]byte(`{"model":"m","messages":[{"role":"user","content":"hi"}],"stream":true}`))
	f.Add([]byte(`{}`))
	f.Fuzz(func(t *testing.T, raw []byte) {
		assertCompatPayloadRoundTrip[ollamaChatRequest](t, raw)
	})
}

func FuzzDecodeCompatibilityPayloadOllamaGenerate(f *testing.F) {
	compatFixtureRequestBody(f, "compat-ollama-generate")
	f.Add([]byte(`{"model":"m","prompt":"hi","stream":false}`))
	f.Add([]byte(`{}`))
	f.Fuzz(func(t *testing.T, raw []byte) {
		assertCompatPayloadRoundTrip[ollamaGenerateRequest](t, raw)
	})
}

func FuzzDecodeCompatibilityPayloadAnthropic(f *testing.F) {
	compatFixtureRequestBody(f, "compat-anthropic-messages")
	f.Add([]byte(`{"model":"m","max_tokens":20,"messages":[{"role":"user","content":[{"type":"text","text":"hi"}]}]}`))
	f.Add([]byte(`{}`))
	f.Fuzz(func(t *testing.T, raw []byte) {
		assertCompatPayloadRoundTrip[anthropicRequest](t, raw)
	})
}

// assertCompatPayloadRoundTrip exercises the strict compatibility decoder
// (unknown fields rejected, exactly one JSON value) and asserts that a
// successful decode round-trips through re-encoding without changing the
// accepted shape.
func assertCompatPayloadRoundTrip[T any](t *testing.T, raw []byte) {
	t.Helper()
	value, err := decodeCompatibilityPayload[T](raw)
	if err != nil {
		return
	}
	remarshalled, err := json.Marshal(value)
	if err != nil {
		t.Fatalf("marshal decoded request: %v", err)
	}
	var round T
	if err := decodeCompatibilityPayloadInto(remarshalled, &round); err != nil {
		t.Fatalf("re-decode of marshalled request failed: %v", err)
	}
}
