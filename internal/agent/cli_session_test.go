package agent

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestSessionUUIDGenerationAndRestore(t *testing.T) {
	id, err := NewSessionUUID()
	if err != nil || !ValidSessionUUID(id) || id[14] != '4' || !strings.ContainsRune("89ab", rune(id[19])) {
		t.Fatalf("generated ID %q, %v", id, err)
	}
	const native = "01234567-89ab-7def-0123-456789abcdef"
	if !ValidSessionUUID(native) {
		t.Fatal("rejected a canonical non-v4 native thread ID")
	}
	for _, bad := range []string{"", native[:35], strings.ToUpper(native), strings.Replace(native, "-", "0", 1), native[:35] + "/"} {
		if ValidSessionUUID(bad) {
			t.Fatalf("accepted malformed ID %q", bad)
		}
	}
}

func TestCLIStreamCancellationAndInterruption(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := Emit(ctx, nil, StreamEvent{}); err != nil {
		t.Fatal(err)
	}
	if err := Emit(ctx, make(chan StreamEvent), StreamEvent{}); !errors.Is(err, context.Canceled) {
		t.Fatalf("blocked stream: %v", err)
	}
	message := CLIInterruptedMessage("native-id", 35*time.Millisecond)
	stream := make(chan StreamEvent, 1)
	EmitInterrupted(stream, "cli-session", &message)
	select {
	case event := <-stream:
		if event.Type != EventInterrupted || event.SessionID != "cli-session" || event.Message != &message ||
			event.Message.ID != "native-id" || event.Message.DurationMs != 35 || event.Message.Role != RoleAssistant {
			t.Fatalf("lost interrupted message metadata: %+v", event.Message)
		}
	default:
		t.Fatal("interruption was not delivered")
	}
}

func TestMappingDirectoryPreservesBackendErrors(t *testing.T) {
	invalid, unavailable := errors.New("invalid"), errors.New("unavailable")
	if _, err := EnsureMappingDirectory("relative", invalid, unavailable); err != invalid {
		t.Fatalf("relative directory: %v", err)
	}
	path := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(path, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := EnsureMappingDirectory(path, invalid, unavailable); err != unavailable {
		t.Fatalf("regular file: %v", err)
	}
	if got := MappingFilename("abc"); got != "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad.json" {
		t.Fatalf("existing mapping filename changed: %q", got)
	}
}
