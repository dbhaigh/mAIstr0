package orchestrator

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/maistr0/maistr0/internal/httpx"
	"github.com/maistr0/maistr0/internal/scheduler"
	"github.com/maistr0/maistr0/internal/taskmgr"
)

type candidateDispatchResult struct {
	err            error
	retryable      bool
	won            bool
	inProgress     bool
	outcomeUnknown bool
	attempted      []scheduler.Assignment
	failureClass   string
	httpStatus     int
}

func (d *dispatcherComponent) runCandidateSeries(
	ctx context.Context,
	taskID string,
	assignment scheduler.Assignment,
	prompt string,
	onWinner func(),
) candidateDispatchResult {
	result := candidateDispatchResult{retryable: true}
	attemptPrompt := prompt
	for validationAttempt := 0; ; validationAttempt++ {
		if err := httpx.CheckWriteFence(ctx); err != nil {
			result.err, result.failureClass, result.retryable = err, "authority_changed", false
			return result
		}
		started := time.Now()
		requestID := taskmgr.DispatchRequestID(taskID, assignment.Subtask.ID)
		attemptNumber, beginErr := d.tasks.BeginDispatchAttemptChecked(taskID, assignment.Subtask.ID, assignment)
		if beginErr != nil {
			if errors.Is(beginErr, taskmgr.ErrDispatchInProgress) || errors.Is(beginErr, taskmgr.ErrSubtaskFinished) {
				result.inProgress = true
				return result
			}
			if errors.Is(beginErr, taskmgr.ErrOutcomeUnknown) {
				result.err = taskmgr.ErrOutcomeUnknown
				result.failureClass = taskmgr.DispatchFailureClassOutcomeUnknown
				result.outcomeUnknown = true
				return result
			}
			result.err = beginErr
			result.retryable = false
			failureClass := "dispatch_error"
			result.failureClass = failureClass
			d.recordDispatchWithAttemptID(
				assignment, requestID, "", "", beginErr, time.Since(started), failureClass, 0,
			)
			return result
		}
		result.attempted = append(result.attempted, assignment)
		attemptID := taskmgr.DispatchAttemptID(taskID, assignment.Subtask.ID, attemptNumber)
		outcome := d.executeSubtaskWithIDs(ctx, assignment, attemptPrompt, requestID, attemptID)
		output, attemptErr, retryable := outcome.output, outcome.err, outcome.retryable
		outcomeUnknown := outcome.outcomeUnknown
		failureClass, httpStatus := outcome.failureClass, outcome.httpStatus
		if dispatchContextFailure(ctx) != nil || httpx.CheckWriteFence(ctx) != nil {
			attemptErr = taskmgr.ErrOutcomeUnknown
			outcomeUnknown = true
			retryable = false
		} else if attemptErr == nil {
			assembled := (dispatchResultAssembler{}).assemble(assignment.Subtask, output)
			output, attemptErr = assembled.output, assembled.err
			if attemptErr != nil {
				retryable = false
				failureClass = assembled.failureClass
			}
		}
		if outcomeUnknown {
			attemptErr = taskmgr.ErrOutcomeUnknown
			retryable = false
			failureClass = taskmgr.DispatchFailureClassOutcomeUnknown
		}

		var persistErr error
		if attemptErr == nil {
			failureClass = "none"
			won, err := d.tasks.CompleteDispatchAttemptWithAssignmentChecked(
				taskID, assignment.Subtask.ID, attemptNumber, &assignment,
				failureClass, httpStatus, time.Since(started), output, onWinner,
			)
			result.won = won
			persistErr = err
		} else {
			persistErr = d.tasks.FinishDispatchAttemptChecked(
				taskID, assignment.Subtask.ID, attemptNumber, taskmgr.DispatchAttemptFailed,
				failureClass, httpStatus, attemptErr, time.Since(started),
			)
		}
		if persistErr != nil {
			retryable = false
			if errors.Is(persistErr, taskmgr.ErrOutcomeUnknown) {
				attemptErr = taskmgr.ErrOutcomeUnknown
				outcomeUnknown = true
				failureClass = taskmgr.DispatchFailureClassOutcomeUnknown
			} else {
				attemptErr = fmt.Errorf("persist dispatch attempt: %w", persistErr)
				failureClass = "persistence"
			}
		}
		if attemptErr != nil && failureClass == "" {
			failureClass = "dispatch_error"
		}
		recordFailureClass := failureClass
		d.recordDispatchWithAttemptID(
			assignment, requestID, attemptID, output, attemptErr,
			time.Since(started), recordFailureClass, httpStatus,
		)
		result.err, result.retryable = attemptErr, retryable
		result.outcomeUnknown = outcomeUnknown
		result.failureClass, result.httpStatus = failureClass, httpStatus
		if failureClass != "validation" ||
			validationAttempt >= assignment.Subtask.MaxRetries || ctx.Err() != nil {
			return result
		}
		attemptPrompt = validationRetryPrompt(prompt, attemptErr, output)
	}
}
