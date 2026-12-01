package logging

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"os"
	"strings"
	"syscall"
	"testing"

	"github.com/maistr0/maistr0/internal/apperr"
)

func TestSafeErrorTypeDescribesTheChainWithoutMessages(t *testing.T) {
	const secret = "PROMPT-OR-CREDENTIAL"
	dial := &net.OpError{
		Op: "dial", Net: "tcp",
		Addr: &net.TCPAddr{IP: net.ParseIP("192.0.2.44"), Port: 7451},
		Err:  os.NewSyscallError("connect", syscall.ECONNREFUSED),
	}
	for _, test := range []struct {
		name string
		err  error
		want []string
	}{
		{"plain error keeps its type", errors.New(secret), []string{"*errors.errorString"}},
		{
			"wrapped network failure names the operation and OS error",
			fmt.Errorf("start %s: %w", secret, &url.Error{Op: "Post", URL: "https://node/" + secret, Err: dial}),
			[]string{"*url.Error(Post)", "*net.OpError(dial tcp)", "*os.SyscallError(connect)", fmt.Sprintf("errno %d", uintptr(syscall.ECONNREFUSED))},
		},
		{
			"application errors report their kind",
			apperr.UnavailableError(fmt.Errorf("%s: %w", secret, io.ErrUnexpectedEOF)),
			[]string{"apperr(" + apperr.Unavailable.Code() + ")", "unexpected EOF"},
		},
		{
			"path errors report the operation, not the path",
			&os.PathError{Op: "open", Path: `C:\Users\` + secret, Err: os.ErrPermission},
			[]string{"(open)", "permission denied"},
		},
		{
			"joined errors report each branch",
			fmt.Errorf("%s: %w", secret, errors.Join(io.EOF, apperr.Invalid(errors.New(secret)))),
			[]string{"EOF", " + ", "apperr(" + apperr.InvalidInput.Code() + ")"},
		},
		{"cancellation keeps its stable name", fmt.Errorf("%s: %w", secret, context.Canceled), []string{"context_canceled"}},
		{"deadline keeps its stable name", fmt.Errorf("%s: %w", secret, context.DeadlineExceeded), []string{"deadline_exceeded"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			got := safeErrorType(test.err)
			for _, want := range test.want {
				if !strings.Contains(got, want) {
					t.Errorf("summary %q does not contain %q", got, want)
				}
			}
			for _, private := range []string{secret, "192.0.2.44", "https://node"} {
				if strings.Contains(got, private) {
					t.Errorf("summary %q exposes %q", got, private)
				}
			}
		})
	}
}

func TestSafeErrorTypeIsBounded(t *testing.T) {
	err := errors.New("leaf")
	for range 100 {
		err = &os.PathError{Op: "open", Path: "p", Err: err}
	}
	branches := make([]error, 50)
	for i := range branches {
		branches[i] = err
	}
	if got := safeErrorType(errors.Join(branches...)); len(got) > maxErrorSummaryLength+3 {
		t.Fatalf("summary length = %d, want at most %d", len(got), maxErrorSummaryLength+3)
	}
}
