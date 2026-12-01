package logging

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"syscall"

	"github.com/maistr0/maistr0/internal/apperr"
)

const (
	maxErrorChainDepth    = 8
	maxJoinedErrors       = 4
	maxErrorSummaryLength = 240
)

// safeSentinels are standard-library errors whose text is a fixed constant.
// They are matched by identity, so no caller-supplied text is ever logged.
var safeSentinels = []error{
	io.EOF, io.ErrUnexpectedEOF, io.ErrClosedPipe, io.ErrShortWrite,
	fs.ErrNotExist, fs.ErrExist, fs.ErrPermission, fs.ErrClosed, fs.ErrInvalid,
	os.ErrDeadlineExceeded, os.ErrProcessDone, net.ErrClosed,
	http.ErrServerClosed, http.ErrHandlerTimeout, http.ErrBodyReadAfterClose,
}

// safeErrorType summarizes an error for logs without its message, which may
// carry prompts, upstream response bodies, or credentials. It reports the
// types along the wrap chain plus details that are structural by
// construction: operation names, OS error codes, application error kinds, and
// fixed standard-library sentinels. Addresses, paths, and URLs are omitted.
func safeErrorType(err error) string {
	switch {
	case errors.Is(err, context.Canceled):
		return "context_canceled"
	case errors.Is(err, context.DeadlineExceeded):
		return "deadline_exceeded"
	}
	summary := strings.Join(describeErrorChain(err, 0), ">")
	if len(summary) > maxErrorSummaryLength {
		summary = summary[:maxErrorSummaryLength] + "..."
	}
	return summary
}

func describeErrorChain(err error, depth int) []string {
	var parts []string
	for ; err != nil && depth < maxErrorChainDepth; depth++ {
		var joined []error
		var next error
		switch wrapper := err.(type) {
		case interface{ Unwrap() []error }:
			joined = wrapper.Unwrap()
		case interface{ Unwrap() error }:
			next = wrapper.Unwrap()
		}
		description, informative := describeError(err)
		// Generic wrappers add nothing unless they end the chain.
		if informative || (next == nil && len(joined) == 0) {
			if len(parts) == 0 || parts[len(parts)-1] != description {
				parts = append(parts, description)
			}
		}
		if len(joined) > 0 {
			branches := make([]string, 0, maxJoinedErrors)
			for _, branch := range joined[:min(len(joined), maxJoinedErrors)] {
				if described := describeErrorChain(branch, depth+1); len(described) > 0 {
					branches = append(branches, strings.Join(described, ">"))
				}
			}
			if len(joined) > maxJoinedErrors {
				branches = append(branches, fmt.Sprintf("%d more", len(joined)-maxJoinedErrors))
			}
			if len(branches) > 0 {
				parts = append(parts, "["+strings.Join(branches, " + ")+"]")
			}
			return parts
		}
		err = next
	}
	return parts
}

// describeError returns a message-free description of one error in a chain
// and whether it says more than "an error was wrapped".
func describeError(err error) (string, bool) {
	for _, sentinel := range safeSentinels {
		if err == sentinel {
			return sentinel.Error(), true
		}
	}
	name := fmt.Sprintf("%T", err)
	switch value := err.(type) {
	case *apperr.Error:
		return "apperr(" + value.Kind.Code() + ")", true
	case apperr.Kind:
		return "apperr(" + value.Code() + ")", true
	case syscall.Errno:
		return fmt.Sprintf("errno %d (%s)", uintptr(value), value.Error()), true
	case *net.OpError:
		return fmt.Sprintf("%s(%s %s)", name, value.Op, value.Net), true
	case *net.DNSError:
		switch {
		case value.IsNotFound:
			return name + "(not found)", true
		case value.IsTimeout:
			return name + "(timeout)", true
		}
		return name, true
	case *fs.PathError:
		return name + "(" + value.Op + ")", true
	case *os.LinkError:
		return name + "(" + value.Op + ")", true
	case *os.SyscallError:
		return name + "(" + value.Syscall + ")", true
	case *url.Error:
		return name + "(" + value.Op + ")", true
	}
	switch name {
	case "*fmt.wrapError", "*fmt.wrapErrors", "*errors.joinError":
		return name, false
	}
	return name, true
}
