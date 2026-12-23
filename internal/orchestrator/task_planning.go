package orchestrator

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/maistr0/maistr0/internal/logging"

	"github.com/maistr0/maistr0/internal/apperr"
	"github.com/maistr0/maistr0/internal/cluster"
	"github.com/maistr0/maistr0/internal/engine"
	"github.com/maistr0/maistr0/internal/httpx"
	"github.com/maistr0/maistr0/internal/inferroute"
	"github.com/maistr0/maistr0/internal/scheduler"
	"github.com/maistr0/maistr0/internal/taskmgr"
)

type createTaskRequest struct {
	Description       string               `json:"description"`
	Subtasks          []scheduler.Subtask  `json:"subtasks,omitempty"`
	Graph             *scheduler.TaskGraph `json:"graph,omitempty"`
	PlanMode          string               `json:"plan_mode,omitempty"`
	RoutingPreference string               `json:"routing_preference,omitempty"`
	RequireReview     bool                 `json:"require_review,omitempty"`
	RequireApproval   bool                 `json:"require_approval,omitempty"`
}

type taskScheduler interface {
	// AssignWithExperience assigns subtasks to eligible nodes using routing
	// history.
	//
	// Parameters: subtasks ([]scheduler.Subtask) are the work items; nodes
	// ([]cluster.NodeStatus) are eligible candidates; experience
	// (scheduler.Experience) supplies historical routing data.
	// Returns: one assignment per schedulable subtask, or an assignment error.
	//
	// References: [request paths](../../docs/architecture.md#request-paths),
	// [task_planning_test.go](task_planning_test.go).
	AssignWithExperience([]scheduler.Subtask, []cluster.NodeStatus, scheduler.Experience) ([]scheduler.Assignment, error)
}

type taskStore interface {
	// CreateWithGraphAndOptionsChecked creates a task with its plan,
	// assignments, and approval requirement after validating the task state.
	//
	// Parameters: description (string) is the task description; graph
	// (*scheduler.TaskGraph) is the dependency graph; assignments
	// ([]scheduler.Assignment) are the scheduled subtasks; requireApproval (bool)
	// requires task approval before completion.
	// Returns: the created task, or an error for invalid input or persistence
	// failure.
	//
	// References: [request paths](../../docs/architecture.md#request-paths),
	// [task_planning_test.go](task_planning_test.go).
	CreateWithGraphAndOptionsChecked(string, *scheduler.TaskGraph, []scheduler.Assignment, bool) (*taskmgr.Task, error)
	// CompleteSubtask records a subtask's output or failure.
	//
	// Parameters: taskID and subtaskID (string) identify the work; output
	// (string) is its result; err (error) is nil on success or the failure cause.
	//
	// References: [request paths](../../docs/architecture.md#request-paths),
	// [task_planning_test.go](task_planning_test.go).
	CompleteSubtask(string, string, string, error)
	// Wait blocks until the task reaches a terminal state or ctx is canceled.
	//
	// Parameters: ctx (context.Context) controls waiting; taskID (string)
	// identifies the task.
	// Returns: the terminal task, or an error if the task is missing or the
	// context is canceled.
	//
	// References: [request paths](../../docs/architecture.md#request-paths),
	// [task_planning_test.go](task_planning_test.go).
	Wait(context.Context, string) (*taskmgr.Task, error)
	// Cancel requests cancellation of the identified task.
	//
	// Parameters: taskID (string) identifies the task to cancel.
	// Returns: true when cancellation was accepted.
	//
	// References: [request paths](../../docs/architecture.md#request-paths),
	// [task_planning_test.go](task_planning_test.go).
	Cancel(string) bool
}

type taskDispatcher interface {
	submitDispatch(string, scheduler.Assignment) error
}

func fencedDispatch(ctx context.Context, dispatcher taskDispatcher) func(string, scheduler.Assignment) error {
	return func(id string, assignment scheduler.Assignment) error {
		if err := httpx.CheckWriteFence(ctx); err != nil {
			return err
		}
		return dispatcher.submitDispatch(id, assignment)
	}
}

type plannerModel interface {
	callNodeGenerateWithOptionsContext(context.Context, string, string, string, float64, int) (string, error)
}

type taskModelProvisioner interface {
	Provision(context.Context, []scheduler.Subtask) error
}

type taskPlanner struct {
	scheduler   taskScheduler
	tasks       taskStore
	dispatch    taskDispatcher
	model       plannerModel
	metrics     *operationalMetrics
	nodes       func() []cluster.NodeStatus
	experience  scheduler.Experience
	provisioner taskModelProvisioner
	planCache   taskPlanCache
}

type taskPlannerAPI interface {
	createTask(context.Context, createTaskRequest) (*taskmgr.Task, error)
	planSubtasks(context.Context, string) (*scheduler.TaskGraph, []scheduler.Subtask, error)
	executeWorkflow(context.Context, string, []scheduler.Subtask, bool) (string, error)
}

type schedulerAdapter struct{}

// AssignWithExperience delegates task assignment to scheduler's shared
// experience-aware implementation.
//
// Parameters: subtasks ([]scheduler.Subtask) are the work items; nodes
// ([]cluster.NodeStatus) are the eligible candidates; experience
// (scheduler.Experience) supplies historical routing data.
// Returns: the assignments, or an error when scheduling fails.
//
// References: [request paths](../../docs/architecture.md#request-paths),
// [task_planning_test.go](task_planning_test.go).
func (schedulerAdapter) AssignWithExperience(subtasks []scheduler.Subtask, nodes []cluster.NodeStatus, experience scheduler.Experience) ([]scheduler.Assignment, error) {
	return scheduler.AssignWithExperience(subtasks, nodes, experience)
}

func newTaskPlanner(
	scheduler taskScheduler,
	tasks taskStore,
	dispatch taskDispatcher,
	model plannerModel,
	nodes func() []cluster.NodeStatus,
	experience scheduler.Experience,
) *taskPlanner {
	return &taskPlanner{
		scheduler: scheduler, tasks: tasks, dispatch: dispatch,
		model: model, nodes: nodes, experience: experience,
	}
}

func (p *taskPlanner) assign(subtasks []scheduler.Subtask, nodes []cluster.NodeStatus) ([]scheduler.Assignment, error) {
	started := time.Now()
	assignments, err := p.scheduler.AssignWithExperience(subtasks, scheduler.LocalTaskNodes(nodes), p.experience)
	if p.metrics != nil {
		p.metrics.recordAssignment(time.Since(started))
	}
	if err != nil {
		return nil, fmt.Errorf("local-only task model assignment: %w", err)
	}
	return assignments, err
}

func (s *Server) createTask(ctx context.Context, req createTaskRequest) (*taskmgr.Task, error) {
	return s.plannerPort().createTask(ctx, req)
}

func (p *taskPlanner) createTask(ctx context.Context, req createTaskRequest) (*taskmgr.Task, error) {
	if strings.TrimSpace(req.Description) == "" {
		return nil, apperr.Invalid(errors.New("description is required"))
	}
	routingPreference, err := normalizeRoutingPreference(req.RoutingPreference)
	if err != nil {
		return nil, apperr.Invalid(err)
	}
	subtasks := req.Subtasks
	graph := req.Graph
	planMode := strings.ToLower(strings.TrimSpace(req.PlanMode))
	modelPlanned := planMode == "auto"
	heuristicGenerated := false

	switch planMode {
	case "", "heuristic", "heuristic_v1":
		if graph != nil {
			if err := graph.Validate(); err != nil {
				return nil, apperr.Invalid(fmt.Errorf("invalid task graph: %w", err))
			}
			sorted, err := graph.TopologicalSort()
			if err != nil {
				return nil, apperr.Invalid(fmt.Errorf("invalid task graph: %w", err))
			}
			subtasks = sorted
		} else if len(subtasks) == 0 {
			if planMode == "heuristic_v1" {
				subtasks = scheduler.DecomposeV1(req.Description)
			} else {
				subtasks = scheduler.Decompose(req.Description)
			}
			heuristicGenerated = true
			var err error
			graph, err = scheduler.TaskGraphFromSubtasks(subtasks)
			if err != nil {
				return nil, apperr.Invalid(fmt.Errorf("build task graph: %w", err))
			}
		} else {
			var err error
			graph, err = scheduler.TaskGraphFromSubtasks(subtasks)
			if err != nil {
				return nil, apperr.Invalid(fmt.Errorf("build task graph: %w", err))
			}
		}
	case "auto":
		if len(subtasks) != 0 || graph != nil {
			return nil, apperr.Invalid(errors.New("subtasks or graph cannot be supplied with plan_mode auto"))
		}
		plannedGraph, plannedSubtasks, err := p.planSubtasks(ctx, req.Description)
		if err != nil {
			return nil, fmt.Errorf("create structured task plan: %w", err)
		}
		graph = plannedGraph
		subtasks = plannedSubtasks
	default:
		return nil, apperr.Invalid(errors.New("plan_mode must be auto, heuristic, or heuristic_v1"))
	}

	subtasks, err = scheduler.ValidatePlan(subtasks)
	if err != nil {
		if modelPlanned {
			return nil, apperr.UpstreamError(err)
		}
		return nil, apperr.Invalid(err)
	}
	if req.RequireReview {
		subtasks = addReviewerSubtask(subtasks)
		subtasks, err = scheduler.ValidatePlan(subtasks)
		if err != nil {
			return nil, apperr.Invalid(err)
		}
		if graph != nil {
			reviewerNode := subtasks[len(subtasks)-1]
			if err := graph.AddNode(reviewerNode); err != nil {
				return nil, apperr.InternalError(fmt.Errorf("task planning: add reviewer node: %w", err))
			}
			for _, dep := range reviewerNode.DependsOn {
				if err := graph.AddEdge(dep, reviewerNode.ID); err != nil {
					return nil, apperr.InternalError(fmt.Errorf("task planning: add reviewer edge: %w", err))
				}
			}
		}
	}
	for i := range subtasks {
		if !heuristicGenerated {
			subtasks[i].Synthesis = false
		}
		if routingPreference != "" {
			subtasks[i].RoutingPreference = routingPreference
		}
		if graph != nil {
			if node, exists := graph.Nodes[subtasks[i].ID]; exists {
				node.Synthesis = subtasks[i].Synthesis
				node.RoutingPreference = subtasks[i].RoutingPreference
				graph.Nodes[subtasks[i].ID] = node
			}
		}
	}
	assignments, err := p.assign(subtasks, p.nodes())
	if err != nil {
		var unassignable *scheduler.UnassignableSubtasksError
		if p.provisioner == nil || !errors.As(err, &unassignable) {
			return nil, apperr.UnavailableError(err)
		}
		unassignableIDs := make(map[string]bool, len(unassignable.SubtaskIDs))
		for _, id := range unassignable.SubtaskIDs {
			unassignableIDs[id] = true
		}
		missing := make([]scheduler.Subtask, 0, len(unassignableIDs))
		for _, subtask := range subtasks {
			if unassignableIDs[subtask.ID] {
				missing = append(missing, subtask)
			}
		}
		if provisionErr := p.provisioner.Provision(ctx, missing); provisionErr != nil {
			return nil, apperr.UnavailableError(fmt.Errorf("%w; automatic model provisioning failed: %v", err, provisionErr))
		}
		assignments, err = p.assign(subtasks, p.nodes())
		if err != nil {
			return nil, apperr.UnavailableError(fmt.Errorf("task remained unassignable after model provisioning: %w", err))
		}
	}
	if len(assignments) != len(subtasks) {
		return nil, apperr.UnavailableError(errors.New("scheduler returned an incomplete assignment"))
	}
	if err := ctx.Err(); err != nil {
		return nil, apperr.ConflictError(fmt.Errorf("task creation canceled before persistence: %w", err))
	}
	if err := httpx.CheckWriteFence(ctx); err != nil {
		return nil, apperr.UnavailableError(err)
	}
	task, err := p.tasks.CreateWithGraphAndOptionsChecked(req.Description, graph, assignments, req.RequireApproval)
	if err != nil {
		return nil, apperr.InternalError(fmt.Errorf("could not persist task: %w", err))
	}
	var admissionErr error
	synchronization := taskmgr.TaskSynchronization{
		Dispatch: fencedDispatch(ctx, p.dispatch),
		OnDispatchFailure: func(assignment scheduler.Assignment, err error) {
			logging.Errorf("orchestrator", "orchestrator: could not queue subtask %s: %v", assignment.Subtask.ID, err)
		},
		Complete: p.tasks.CompleteSubtask,
	}
	for _, assignment := range assignments {
		if err := synchronization.DispatchAssignment(task.ID, assignment); err != nil {
			admissionErr = errors.Join(admissionErr, err)
		}
	}
	if admissionErr != nil {
		return task, apperr.UnavailableError(fmt.Errorf("task %s was persisted but dispatch admission failed: %w", task.ID, admissionErr))
	}
	return task, nil
}

func (s *Server) executeWorkflow(ctx context.Context, description string, subtasks []scheduler.Subtask, requireReview bool) (string, error) {
	return s.plannerPort().executeWorkflow(ctx, description, subtasks, requireReview)
}

func (p *taskPlanner) executeWorkflow(ctx context.Context, description string, subtasks []scheduler.Subtask, requireReview bool) (string, error) {
	planMode := ""
	if len(subtasks) == 0 {
		planMode = "auto"
	}
	task, err := p.createTask(ctx, createTaskRequest{
		Description:   description,
		Subtasks:      subtasks,
		PlanMode:      planMode,
		RequireReview: requireReview,
	})
	if err != nil {
		if task != nil {
			// Best-effort cancel: the task was persisted but dispatch
			// failed, so cancel it to avoid a zombie. A cancel failure
			// here is not actionable — the original error is returned.
			_ = p.tasks.Cancel(task.ID)
		}
		return "", err
	}
	result, err := p.tasks.Wait(ctx, task.ID)
	if err != nil {
		if errors.Is(err, context.Canceled) || ctx.Err() != nil {
			// Best-effort cancel on context cancellation: the workflow
			// was abandoned, so cancel the task. A cancel failure here
			// is not actionable — the context error is returned.
			_ = p.tasks.Cancel(task.ID)
			return "", apperr.ConflictError(fmt.Errorf("workflow %s: %w", task.ID, err))
		}
		return "", apperr.InternalError(fmt.Errorf("workflow %s: %w", task.ID, err))
	}
	if result.Status != taskmgr.StatusCompleted {
		if result.Error != "" {
			return "", apperr.UpstreamError(fmt.Errorf("workflow %s %s: %s", task.ID, result.Status, result.Error))
		}
		return "", apperr.UpstreamError(fmt.Errorf("workflow %s ended with status %s", task.ID, result.Status))
	}
	return result.Result, nil
}

func addReviewerSubtask(subtasks []scheduler.Subtask) []scheduler.Subtask {
	id := "review"
	existing := make(map[string]bool, len(subtasks))
	dependencies := make([]string, 0, len(subtasks))
	for _, subtask := range subtasks {
		existing[subtask.ID] = true
		dependencies = append(dependencies, subtask.ID)
	}
	for suffix := 2; existing[id]; suffix++ {
		id = fmt.Sprintf("review-%d", suffix)
	}
	return append(subtasks, scheduler.Subtask{
		ID: id, Description: "Review the completed work and approve it only if it meets the expected outputs and contains no unsupported claims.",
		Role: "reviewer", TaskType: "general", DependsOn: dependencies,
		ExpectedOutput: "A JSON object with approved=true or false and an issues array.",
		OutputFormat:   "json", RequiredFields: []string{"approved", "issues"},
	})
}

func (p *taskPlanner) planSubtasks(ctx context.Context, description string) (*scheduler.TaskGraph, []scheduler.Subtask, error) {
	key := normalizedPlanCacheKey(description)
	if graph, subtasks, ok := p.planCache.get(key); ok {
		return graph, subtasks, nil
	}
	graph, subtasks, err := p.planSubtasksUncached(ctx, description)
	if err != nil {
		return nil, nil, err
	}
	subtasks, err = scheduler.ValidatePlan(subtasks)
	if err != nil {
		return nil, nil, apperr.UpstreamError(fmt.Errorf("planner task validation: %w", err))
	}
	for _, subtask := range subtasks {
		if _, exists := graph.Nodes[subtask.ID]; exists {
			graph.Nodes[subtask.ID] = subtask.Clone()
		}
	}
	p.planCache.put(key, graph, subtasks)
	return graph, subtasks, nil
}

func (p *taskPlanner) planSubtasksUncached(ctx context.Context, description string) (*scheduler.TaskGraph, []scheduler.Subtask, error) {
	planning := scheduler.Subtask{ID: "plan", Description: "Create a workflow plan", TaskType: "general"}
	nodes := p.nodes()
	failedModels := make(map[string]map[string]struct{})
	var lastModelErr error
	var lastPlanErr error
	provisionAttempted := false
	for {
		if err := ctx.Err(); err != nil {
			return nil, nil, apperr.UpstreamError(err)
		}
		candidates := make([]cluster.NodeStatus, len(nodes))
		for i, node := range nodes {
			candidates[i] = node
			if len(failedModels[node.ID]) == 0 {
				continue
			}
			candidates[i].Models = make([]engine.Model, 0, len(node.Models))
			for _, model := range node.Models {
				if _, failed := failedModels[node.ID][model.Name]; !failed {
					candidates[i].Models = append(candidates[i].Models, model)
				}
			}
		}
		assignments, err := p.assign([]scheduler.Subtask{planning}, candidates)
		if err != nil {
			if !provisionAttempted && lastModelErr == nil && lastPlanErr == nil && p.provisioner != nil {
				provisionAttempted = true
				if provisionErr := p.provisioner.Provision(ctx, []scheduler.Subtask{planning}); provisionErr != nil {
					return nil, nil, apperr.UnavailableError(fmt.Errorf("select planning model: %w; ensure a normal model is available or a shard group is ready (failed groups cannot run tasks); automatic model acquisition failed: %v", err, provisionErr))
				}
				nodes = p.nodes()
				continue
			}
			if lastPlanErr != nil {
				return nil, nil, lastPlanErr
			}
			if lastModelErr != nil {
				return nil, nil, apperr.UpstreamError(fmt.Errorf("all planning model attempts failed: %w", lastModelErr))
			}
			wrapped := fmt.Errorf("select planning model: %w; ensure a normal model is available or a shard group is ready (failed groups cannot run tasks)", err)
			var unassignable *scheduler.UnassignableSubtasksError
			if errors.Is(err, scheduler.ErrNoHealthyNodes) || errors.As(err, &unassignable) {
				return nil, nil, apperr.UnavailableError(wrapped)
			}
			return nil, nil, apperr.UpstreamError(wrapped)
		}
		if len(assignments) != 1 {
			return nil, nil, apperr.UpstreamError(errors.New("scheduler returned no planning model"))
		}

		assignment := assignments[0]
		prompt := fmt.Sprintf(`You are the mAIstr0 workflow planner. Convert the user's request into a small, executable dependency-aware task plan. Return only one JSON object with either this shape:
{"graph":{"nodes":{"research":{"id":"research","description":"...","role":"researcher","task_type":"general","depends_on":[],"expected_output":"...","output_format":"text","required_capabilities":[]}},"edges":[]}}
or this shape:
{"subtasks":[{"id":"research","description":"...","role":"researcher","task_type":"general","depends_on":[],"expected_output":"...","output_format":"text","required_capabilities":[],"max_retries":0}]}

Use only these roles: researcher, analyst, coder, writer, reviewer, summarizer, translator, general.
Use task_type values supported by a local model registry when relevant: code, summarize, translate, math, vision, creative, general.
Supported capability tags: researcher, coder, writer, summarizer, translator, long-context, vision, math, fast, high-quality.
Use required_capabilities only for essential model or hardware requirements, not the task's role. Ordinary writing, poetry, and summaries can use a general text model with required_capabilities [].
Make independent tasks parallel; add depends_on only when a task genuinely needs another task's result. Keep the plan focused, use 1-8 tasks, and set expected_output for each task. Use output_format json and required_fields only when the result must be machine-readable. JSON output gets one corrective retry by default; use max_retries 0 for plain-text output and at most 2 for any task.
User request:
%s`, strings.TrimSpace(description))
		for attempt := 0; attempt < 2; attempt++ {
			if err := ctx.Err(); err != nil {
				return nil, nil, apperr.UpstreamError(err)
			}
			output, modelErr := p.model.callNodeGenerateWithOptionsContext(ctx, assignment.Address, assignment.Model, prompt, 0.1, 2048)
			if err := ctx.Err(); err != nil {
				return nil, nil, apperr.UpstreamError(err)
			}
			if modelErr != nil {
				lastModelErr = fmt.Errorf("planning model %s on node %s: %w", assignment.Model, assignment.NodeID, modelErr)
				var rejected *nodeResponseError
				if !errors.As(modelErr, &rejected) || rejected.statusCode != http.StatusNotFound || !inferroute.MissingModelResponse([]byte(rejected.body)) {
					return nil, nil, apperr.UpstreamError(lastModelErr)
				}
				break
			}
			graph, subtasks, planErr := decodeTaskPlan(output)
			if planErr == nil {
				return graph, subtasks, nil
			}
			lastPlanErr = planErr
			logging.Warnf("orchestrator", "planning model %s on node %s returned an invalid plan (attempt %d of 2)", assignment.Model, assignment.NodeID, attempt+1)
			// Do not echo untrusted model output, which can contain private data.
			prompt += "\nYour previous response was not a valid executable plan. Return only the requested JSON object, without reasoning, commentary, or markdown. Include 1-8 tasks with unique IDs, nonempty descriptions, and valid acyclic dependencies."
		}
		if ctx.Err() != nil {
			return nil, nil, apperr.UpstreamError(ctx.Err())
		}
		if failedModels[assignment.NodeID] == nil {
			failedModels[assignment.NodeID] = make(map[string]struct{})
		}
		failedModels[assignment.NodeID][assignment.Model] = struct{}{}
	}
}

func normalizeRoutingPreference(value string) (string, error) {
	preference := strings.ToLower(strings.TrimSpace(value))
	if preference == "" || preference == scheduler.RoutingPreferenceQuality ||
		preference == scheduler.RoutingPreferenceLatency {
		return preference, nil
	}
	return "", errors.New("routing_preference must be quality or latency")
}

func extractJSONObject(output string) ([]byte, error) {
	start := strings.IndexByte(output, '{')
	if start < 0 {
		return nil, errors.New("no JSON object found")
	}
	depth := 0
	inString := false
	escaped := false
	for i := start; i < len(output); i++ {
		switch char := output[i]; {
		case inString && escaped:
			escaped = false
		case inString && char == '\\':
			escaped = true
		case char == '"':
			inString = !inString
		case !inString && char == '{':
			depth++
		case !inString && char == '}':
			depth--
			if depth == 0 {
				return []byte(output[start : i+1]), nil
			}
		}
	}
	return nil, errors.New("unterminated JSON object")
}

func ensureJSONEOF(decoder *json.Decoder) error {
	var trailing any
	if err := decoder.Decode(&trailing); !errors.Is(err, io.EOF) {
		if err == nil {
			return errors.New("multiple JSON values")
		}
		return err
	}
	return nil
}

func normalizeTaskOutput(subtask scheduler.Subtask, output string) string {
	if subtask.OutputFormat != "json" {
		return output
	}
	trimmed := strings.TrimSpace(output)
	lines := strings.Split(trimmed, "\n")
	if len(lines) >= 3 {
		opening := strings.TrimSpace(strings.TrimSuffix(lines[0], "\r"))
		closing := strings.TrimSpace(strings.TrimSuffix(lines[len(lines)-1], "\r"))
		if (opening == "```" || strings.EqualFold(opening, "```json")) && closing == "```" {
			trimmed = strings.TrimSpace(strings.Join(lines[1:len(lines)-1], "\n"))
		}
	}
	if len(trimmed) >= 4 && strings.HasPrefix(trimmed, "{") && strings.HasSuffix(trimmed, "}") {
		inner := strings.TrimSpace(trimmed[1 : len(trimmed)-1])
		if strings.HasPrefix(inner, "{") && json.Valid([]byte(inner)) {
			return inner
		}
	}
	return trimmed
}

func validateTaskOutput(subtask scheduler.Subtask, output string) error {
	if strings.TrimSpace(output) == "" {
		return errors.New("worker returned an empty result")
	}
	if subtask.OutputFormat != "json" {
		return nil
	}
	output = normalizeTaskOutput(subtask, output)
	var object map[string]json.RawMessage
	decoder := json.NewDecoder(strings.NewReader(output))
	if err := decoder.Decode(&object); err != nil {
		return fmt.Errorf("result is not valid JSON: %w", err)
	}
	if err := ensureJSONEOF(decoder); err != nil {
		return fmt.Errorf("result is not one JSON value: %w", err)
	}
	if object == nil {
		return errors.New("result must be a JSON object")
	}
	for _, field := range subtask.RequiredFields {
		if value, ok := object[field]; !ok || bytes.Equal(bytes.TrimSpace(value), []byte("null")) {
			return fmt.Errorf("result is missing required field %q", field)
		}
	}
	if subtask.Role == "reviewer" {
		var approved bool
		if err := json.Unmarshal(object["approved"], &approved); err != nil {
			return errors.New("review result field approved must be a boolean")
		}
		if !approved {
			return fmt.Errorf("reviewer rejected the workflow output: %s", strings.TrimSpace(string(object["issues"])))
		}
	}
	return nil
}
