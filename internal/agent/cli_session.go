package agent

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"time"
)

// NewSessionUUID creates a random v4 ID for backends that use UUID sessions.
func NewSessionUUID() (string, error) {
	var raw [16]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", err
	}
	raw[6] = raw[6]&0x0f | 0x40
	raw[8] = raw[8]&0x3f | 0x80
	encoded := hex.EncodeToString(raw[:])
	return encoded[:8] + "-" + encoded[8:12] + "-" + encoded[12:16] + "-" + encoded[16:20] + "-" + encoded[20:], nil
}

// ValidSessionUUID checks canonical lowercase spelling, not the version
// bits: restored sessions and CLI-native thread IDs need not be v4.
func ValidSessionUUID(id string) bool {
	if len(id) != 36 {
		return false
	}
	for index, char := range id {
		switch index {
		case 8, 13, 18, 23:
			if char != '-' {
				return false
			}
		default:
			if (char < '0' || char > '9') && (char < 'a' || char > 'f') {
				return false
			}
		}
	}
	return true
}

// Emit waits for the stream consumer or cancellation. A nil stream opts out.
func Emit(ctx context.Context, stream chan<- StreamEvent, event StreamEvent) error {
	if stream == nil {
		return nil
	}
	select {
	case stream <- event:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// EmitInterrupted gives the consumer a bounded chance to receive the last
// event after the turn context has already been canceled.
func EmitInterrupted(stream chan<- StreamEvent, sessionID string, message *Message) {
	if stream == nil {
		return
	}
	event := StreamEvent{Type: EventInterrupted, SessionID: sessionID, Content: message.Content, Message: message}
	timer := time.NewTimer(50 * time.Millisecond)
	defer timer.Stop()
	select {
	case stream <- event:
	case <-timer.C:
	}
}

// CLIInterruptedMessage preserves the backend's own message ID scheme.
func CLIInterruptedMessage(id string, duration time.Duration) Message {
	return Message{
		ID: id, Role: RoleAssistant, Content: "Session interrupted.",
		Timestamp: time.Now(), DurationMs: duration.Milliseconds(),
	}
}
