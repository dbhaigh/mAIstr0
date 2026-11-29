package orchestrator

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/maistr0/maistr0/internal/logging"
	"github.com/maistr0/maistr0/internal/scheduler"
	"github.com/maistr0/maistr0/internal/shard"
)

type ShardIntentState string

const (
	ShardIntentPending     ShardIntentState = "pending"
	ShardIntentReconciling ShardIntentState = "reconciling"
	ShardIntentReady       ShardIntentState = "ready"
	ShardIntentDegraded    ShardIntentState = "degraded"
	ShardIntentFailed      ShardIntentState = "failed"
	ShardIntentEvicting    ShardIntentState = "evicting"
	ShardIntentRetired     ShardIntentState = "retired"
	ShardIntentDefaultIdle                  = 15 * time.Minute
	ShardIntentRepairDelay                  = 10 * time.Second
)

// ShardIntent is the durable desired state for one model deployment. It stores
// model requirements rather than request prompts or generated content.
type ShardIntent struct {
	ID              string             `json:"id"`
	Model           string             `json:"model,omitempty"`
	Profile         shard.ModelProfile `json:"profile,omitempty"`
	Requirement     ShardRequirement   `json:"requirement"`
	Policy          ShardIntentPolicy  `json:"policy"`
	State           ShardIntentState   `json:"state"`
	DeploymentID    string             `json:"deployment_id,omitempty"`
	Generation      uint64             `json:"generation"`
	ActiveLeases    int                `json:"active_leases,omitempty"`
	LastUsedAt      time.Time          `json:"last_used_at"`
	CreatedAt       time.Time          `json:"created_at"`
	UpdatedAt       time.Time          `json:"updated_at"`
	NextReconcileAt time.Time          `json:"next_reconcile_at,omitempty"`
	Failure         string             `json:"failure,omitempty"`
	RepairAttempts  int                `json:"repair_attempts,omitempty"`
}

// ShardRequirement is the persistent, prompt-free subset of scheduler demand.
type ShardRequirement struct {
	TaskType             string   `json:"task_type,omitempty"`
	RequiredCapabilities []string `json:"required_capabilities,omitempty"`
	PreferredModel       string   `json:"preferred_model,omitempty"`
	MinModelSizeGB       float64  `json:"min_model_size_gb,omitempty"`
	RequestedContext     int      `json:"requested_context,omitempty"`
	ExpectedOutputTokens int      `json:"expected_output_tokens,omitempty"`
}

type ShardIntentPolicy struct {
	AllowedModes        []shard.Mode `json:"allowed_modes,omitempty"`
	AutoCreate          bool         `json:"auto_create"`
	AutoRepair          bool         `json:"auto_repair"`
	AutoEvict           bool         `json:"auto_evict"`
	PreferWholeModel    bool         `json:"prefer_whole_model"`
	Protected           bool         `json:"protected,omitempty"`
	MaxNodes            int          `json:"max_nodes,omitempty"`
	IdleTimeoutSeconds  int          `json:"idle_timeout_seconds,omitempty"`
	MaxColdStartSeconds int          `json:"max_cold_start_seconds,omitempty"`
	MaxRepairAttempts   int          `json:"max_repair_attempts,omitempty"`
}

type ShardIntentStore interface {
	SaveShardIntent(model string, intent []byte) error
	ShardIntents() ([][]byte, error)
	DeleteShardIntent(model string) error
}

type shardDeploymentAdapter interface {
	Mode() shard.Mode
	Plan(context.Context, ShardIntent) (ShardPlanEstimate, error)
	Deploy(context.Context, ShardIntent) (ShardGroup, error)
}

type ShardPlanEstimate struct {
	Mode       shard.Mode
	Nodes      int
	WholeModel bool
	Cost       int64
}

type shardReconcileFlight struct {
	done  chan struct{}
	group ShardGroup
	err   error
}

// ShardReconciler owns durable desired state and serializes work per model.
// Locks protect only the maps; persistence and deployment calls run unlocked.
type ShardReconciler struct {
	mu        sync.Mutex
	persistMu sync.Mutex
	intents   map[string]ShardIntent
	flights   map[string]*shardReconcileFlight
	leases    map[string]int
	store     ShardIntentStore
	groups    *ShardManager
	adapters  []shardDeploymentAdapter
	now       func() time.Time
}

func NewShardReconciler(store ShardIntentStore, groups *ShardManager, adapters ...shardDeploymentAdapter) (*ShardReconciler, error) {
	if groups == nil {
		return nil, errors.New("shard reconciler requires a shard manager")
	}
	reconciler := &ShardReconciler{
		intents: make(map[string]ShardIntent), flights: make(map[string]*shardReconcileFlight),
		leases: make(map[string]int), store: store, groups: groups, adapters: adapters,
		now: time.Now,
	}
	if store == nil {
		return reconciler, nil
	}
	payloads, err := store.ShardIntents()
	if err != nil {
		return nil, fmt.Errorf("load shard intents: %w", err)
	}
	for _, payload := range payloads {
		var intent ShardIntent
		if err := json.Unmarshal(payload, &intent); err != nil {
			return nil, fmt.Errorf("decode shard intent: %w", err)
		}
		key, err := normalizeShardIntent(&intent)
		if err != nil {
			return nil, fmt.Errorf("restore shard intent: %w", err)
		}
		intent.ActiveLeases = 0
		if intent.State == ShardIntentReconciling || intent.State == ShardIntentEvicting {
			intent.State = ShardIntentPending
		}
		reconciler.intents[key] = intent
	}
	for _, group := range groups.List() {
		if group.State == ShardGroupFailed || group.State == ShardGroupStopped {
			continue
		}
		key := strings.ToLower(strings.TrimSpace(group.Model.Name))
		if _, exists := reconciler.intents[key]; exists {
			continue
		}
		intent := shardIntentFromGroup(group, true)
		intent.ID = key
		reconciler.intents[key] = intent
		if err := reconciler.persistCurrent(key); err != nil {
			return nil, fmt.Errorf("persist restored shard intent: %w", err)
		}
	}
	return reconciler, nil
}

func DefaultShardIntent(subtask scheduler.Subtask) ShardIntent {
	requirement := ShardRequirement{
		TaskType:             subtask.TaskType,
		RequiredCapabilities: append([]string(nil), subtask.RequiredCapabilities...),
		PreferredModel:       subtask.PreferredModel,
		MinModelSizeGB:       subtask.MinModelSizeGB,
		ExpectedOutputTokens: 2048,
	}
	return ShardIntent{
		Model: subtask.PreferredModel, Requirement: requirement,
		Policy: ShardIntentPolicy{
			AutoCreate: true, AutoRepair: true, AutoEvict: true,
			PreferWholeModel: true, MaxNodes: 4,
			IdleTimeoutSeconds:  int(ShardIntentDefaultIdle / time.Second),
			MaxColdStartSeconds: 600, MaxRepairAttempts: 5,
		},
	}
}

func (r *ShardReconciler) Ensure(ctx context.Context, requested ShardIntent) (ShardGroup, error) {
	explicitDemand := requested.ID == ""
	key, err := normalizeShardIntent(&requested)
	if err != nil {
		return ShardGroup{}, err
	}
	if requested.Policy.MaxColdStartSeconds > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, time.Duration(requested.Policy.MaxColdStartSeconds)*time.Second)
		defer cancel()
	}
	now := r.now().UTC()
	r.mu.Lock()
	existing, exists := r.intents[key]
	if exists {
		if existing.State == ShardIntentRetired && explicitDemand {
			requested.ID = existing.ID
			requested.CreatedAt = existing.CreatedAt
			requested.Generation = existing.Generation + 1
		} else {
			requested = mergeShardIntent(existing, requested)
		}
	} else {
		requested.ID = key
		requested.CreatedAt = now
	}
	requested.UpdatedAt = now
	requested.LastUsedAt = now
	if flight := r.flights[key]; flight != nil {
		r.mu.Unlock()
		select {
		case <-ctx.Done():
			return ShardGroup{}, ctx.Err()
		case <-flight.done:
			return flight.group, flight.err
		}
	}
	flight := &shardReconcileFlight{done: make(chan struct{})}
	r.flights[key] = flight
	r.intents[key] = requested
	r.mu.Unlock()

	group, err := r.reconcile(ctx, key, requested)
	r.mu.Lock()
	flight.group, flight.err = group, err
	delete(r.flights, key)
	close(flight.done)
	r.mu.Unlock()
	return group, err
}

func (r *ShardReconciler) reconcile(ctx context.Context, key string, requested ShardIntent) (ShardGroup, error) {
	if group, ok := r.compatibleGroup(requested); ok {
		if err := r.updateIntent(key, func(intent *ShardIntent) {
			intent.State = ShardIntentReady
			intent.DeploymentID = group.ID
			intent.Generation++
			intent.Failure = ""
			intent.NextReconcileAt = time.Time{}
		}); err != nil {
			return ShardGroup{}, fmt.Errorf("persist reusable shard intent: %w", err)
		}
		return group, nil
	}
	if !requested.Policy.AutoCreate {
		return ShardGroup{}, fmt.Errorf("shard intent %s is not ready and automatic creation is disabled", key)
	}
	if requested.RepairAttempts >= requested.Policy.MaxRepairAttempts {
		return ShardGroup{}, fmt.Errorf("shard intent %s exhausted %d repair attempts: %s",
			key, requested.Policy.MaxRepairAttempts, requested.Failure)
	}
	if err := r.updateIntent(key, func(intent *ShardIntent) {
		intent.State = ShardIntentReconciling
		intent.Failure = ""
	}); err != nil {
		return ShardGroup{}, fmt.Errorf("persist shard intent reconciliation: %w", err)
	}

	estimates := make([]struct {
		adapter shardDeploymentAdapter
		plan    ShardPlanEstimate
	}, 0, len(r.adapters))
	var planErrors []error
	for _, adapter := range r.adapters {
		if !intentAllowsMode(requested, adapter.Mode()) {
			continue
		}
		estimate, err := adapter.Plan(ctx, requested)
		if err != nil {
			planErrors = append(planErrors, fmt.Errorf("%s: %w", adapter.Mode(), err))
			continue
		}
		estimates = append(estimates, struct {
			adapter shardDeploymentAdapter
			plan    ShardPlanEstimate
		}{adapter, estimate})
	}
	sort.SliceStable(estimates, func(i, j int) bool {
		left, right := estimates[i].plan, estimates[j].plan
		if requested.Policy.PreferWholeModel && left.WholeModel != right.WholeModel {
			return left.WholeModel
		}
		if left.Nodes != right.Nodes {
			return left.Nodes < right.Nodes
		}
		return left.Cost < right.Cost
	})
	for _, candidate := range estimates {
		group, err := candidate.adapter.Deploy(ctx, requested)
		if err == nil && group.State == ShardGroupReady {
			if persistErr := r.updateIntent(key, func(intent *ShardIntent) {
				intent.Model = group.Model.Name
				intent.Profile = group.Model
				intent.State = ShardIntentReady
				intent.DeploymentID = ""
				if !strings.HasPrefix(group.ID, "whole-model:") {
					intent.DeploymentID = group.ID
				}
				intent.Generation++
				intent.LastUsedAt = r.now().UTC()
				intent.Failure = ""
				intent.NextReconcileAt = time.Time{}
				intent.RepairAttempts = 0
			}); persistErr != nil {
				return ShardGroup{}, fmt.Errorf("persist ready shard intent: %w", persistErr)
			}
			return group, nil
		}
		if err != nil {
			planErrors = append(planErrors, fmt.Errorf("deploy %s: %w", candidate.adapter.Mode(), err))
		} else {
			planErrors = append(planErrors, fmt.Errorf("deploy %s: group ended in state %s", candidate.adapter.Mode(), group.State))
		}
	}
	if len(estimates) == 0 && len(planErrors) == 0 {
		planErrors = append(planErrors, errors.New("no shard deployment adapter supports this intent"))
	}
	cause := errors.Join(planErrors...)
	persistErr := r.updateIntent(key, func(intent *ShardIntent) {
		intent.State = ShardIntentFailed
		intent.Failure = cause.Error()
		intent.RepairAttempts++
		intent.NextReconcileAt = r.now().Add(ShardIntentRepairDelay)
	})
	if persistErr != nil {
		return ShardGroup{}, fmt.Errorf("reconcile shard intent %s: %w", key, errors.Join(cause, persistErr))
	}
	return ShardGroup{}, fmt.Errorf("reconcile shard intent %s: %w", key, cause)
}

func (r *ShardReconciler) compatibleGroup(intent ShardIntent) (ShardGroup, bool) {
	for _, group := range r.groups.List() {
		if group.State != ShardGroupReady || (intent.Model != "" && !strings.EqualFold(group.Model.Name, intent.Model)) {
			continue
		}
		if intent.Profile.RequestedContext > 0 && intent.Profile.RequestedContext > group.Model.RequestedContext {
			continue
		}
		if intent.Policy.MaxNodes > 0 && len(group.Plan.Nodes) > intent.Policy.MaxNodes {
			continue
		}
		if !intentAllowsMode(intent, group.Mode) {
			continue
		}
		if intent.Model == "" {
			return group, true
		}
		return group, true
	}
	return ShardGroup{}, false
}

func (r *ShardReconciler) Acquire(ctx context.Context, requested ShardIntent) (ShardGroup, func(), error) {
	group, err := r.Ensure(ctx, requested)
	if err != nil {
		return ShardGroup{}, nil, err
	}
	key, _ := normalizeShardIntent(&requested)
	r.mu.Lock()
	r.leases[key]++
	r.mu.Unlock()
	var once sync.Once
	return group, func() {
		once.Do(func() {
			now := r.now().UTC()
			r.mu.Lock()
			if r.leases[key] > 0 {
				r.leases[key]--
			}
			if intent, ok := r.intents[key]; ok {
				intent.LastUsedAt = now
				r.intents[key] = intent
			}
			r.mu.Unlock()
			if err := r.persistCurrent(key); err != nil {
				logging.Errorf("orchestrator", "persist shard demand for %s failed: %v", key, err)
			}
		})
	}, nil
}

func (r *ShardReconciler) Sweep(ctx context.Context) error {
	r.mu.Lock()
	intents := make([]ShardIntent, 0, len(r.intents))
	for _, intent := range r.intents {
		intents = append(intents, intent)
	}
	r.mu.Unlock()
	var result error
	for _, intent := range intents {
		key := intent.ID
		r.mu.Lock()
		leases := r.leases[key]
		r.mu.Unlock()
		group, exists := r.groups.Get(intent.DeploymentID)
		needsRepair := exists && group.State != ShardGroupReady || !exists && intent.DeploymentID != ""
		if needsRepair && intent.Policy.AutoRepair &&
			intent.RepairAttempts < intent.Policy.MaxRepairAttempts &&
			leases == 0 && !intent.NextReconcileAt.After(r.now()) {
			intent.State = ShardIntentPending
			if _, err := r.Ensure(ctx, intent); err != nil {
				result = errors.Join(result, err)
			}
			continue
		}
		timeout := time.Duration(intent.Policy.IdleTimeoutSeconds) * time.Second
		if timeout <= 0 {
			timeout = ShardIntentDefaultIdle
		}
		if intent.Policy.AutoEvict && !intent.Policy.Protected && leases == 0 &&
			intent.State == ShardIntentReady && !intent.LastUsedAt.IsZero() && r.now().Sub(intent.LastUsedAt) >= timeout {
			if group, ok := r.groups.Get(intent.DeploymentID); ok {
				if err := r.updateIntent(key, func(current *ShardIntent) { current.State = ShardIntentEvicting }); err != nil {
					result = errors.Join(result, err)
					continue
				}
				if err := r.groups.Delete(ctx, group.ID); err != nil {
					persistErr := r.updateIntent(key, func(current *ShardIntent) {
						current.State = ShardIntentFailed
						current.Failure = err.Error()
					})
					result = errors.Join(result, fmt.Errorf("evict shard intent %s: %w", key, err), persistErr)
				} else {
					if err := r.updateIntent(key, func(current *ShardIntent) {
						current.State = ShardIntentRetired
						current.DeploymentID = ""
					}); err != nil {
						result = errors.Join(result, err)
					}
				}
			}
		}
	}
	return result
}

func (r *ShardReconciler) updateIntent(key string, change func(*ShardIntent)) error {
	r.mu.Lock()
	intent, ok := r.intents[key]
	if !ok {
		r.mu.Unlock()
		return fmt.Errorf("shard intent %s no longer exists", key)
	}
	if ok {
		change(&intent)
		intent.UpdatedAt = r.now().UTC()
		intent.ActiveLeases = r.leases[key]
		r.intents[key] = intent
		r.mu.Unlock()
		return r.persistCurrent(key)
	}
	r.mu.Unlock()
	return nil
}

func (r *ShardReconciler) RememberGroup(group ShardGroup, protected bool) error {
	intent := shardIntentFromGroup(group, protected)
	key, err := normalizeShardIntent(&intent)
	if err != nil {
		return err
	}
	intent.ID = key
	r.mu.Lock()
	r.intents[key] = intent
	r.mu.Unlock()
	return r.persistCurrent(key)
}

func (r *ShardReconciler) ForgetGroup(groupID string) error {
	r.mu.Lock()
	keys := make([]string, 0)
	for key, intent := range r.intents {
		if intent.DeploymentID != groupID {
			continue
		}
		keys = append(keys, key)
	}
	r.mu.Unlock()
	r.persistMu.Lock()
	if r.store != nil {
		for _, key := range keys {
			if err := r.store.DeleteShardIntent(key); err != nil {
				r.persistMu.Unlock()
				return fmt.Errorf("delete shard intent %s: %w", key, err)
			}
		}
	}
	r.persistMu.Unlock()
	r.mu.Lock()
	for _, key := range keys {
		delete(r.intents, key)
		delete(r.leases, key)
	}
	r.mu.Unlock()
	return nil
}

func (r *ShardReconciler) DeleteDeployment(ctx context.Context, groupID string) error {
	group, ok := r.groups.Get(groupID)
	if !ok {
		return errShardGroupNotFound
	}
	key := strings.ToLower(strings.TrimSpace(group.Model.Name))
	r.mu.Lock()
	intent, hasIntent := r.intents[key]
	flight := r.flights[key]
	r.mu.Unlock()
	if flight != nil {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-flight.done:
		}
	}
	if hasIntent {
		if err := r.updateIntent(key, func(current *ShardIntent) {
			current.State = ShardIntentEvicting
			current.Policy.AutoCreate = false
			current.Policy.AutoRepair = false
		}); err != nil {
			return fmt.Errorf("mark shard intent for deletion: %w", err)
		}
	}
	if err := r.groups.Delete(ctx, groupID); err != nil {
		if hasIntent {
			restoreErr := r.RememberGroup(group, intent.Policy.Protected)
			return errors.Join(err, restoreErr)
		}
		return err
	}
	return r.updateIntent(key, func(current *ShardIntent) {
		current.State = ShardIntentRetired
		current.DeploymentID = ""
		current.ActiveLeases = 0
		current.Failure = ""
	})
}

func (r *ShardReconciler) Touch(model string) error {
	key := strings.ToLower(strings.TrimSpace(model))
	r.mu.Lock()
	intent, ok := r.intents[key]
	if !ok {
		r.mu.Unlock()
		return nil
	}
	intent.LastUsedAt = r.now().UTC()
	intent.UpdatedAt = intent.LastUsedAt
	r.intents[key] = intent
	r.mu.Unlock()
	return r.persistCurrent(key)
}

func (r *ShardReconciler) persistCurrent(key string) error {
	if r.store == nil {
		return nil
	}
	r.persistMu.Lock()
	defer r.persistMu.Unlock()
	r.mu.Lock()
	intent, ok := r.intents[key]
	r.mu.Unlock()
	if !ok {
		return fmt.Errorf("shard intent %s no longer exists", key)
	}
	payload, err := json.Marshal(intent)
	if err != nil {
		return fmt.Errorf("encode shard intent: %w", err)
	}
	return r.store.SaveShardIntent(key, payload)
}

func normalizeShardIntent(intent *ShardIntent) (string, error) {
	model := strings.ToLower(strings.TrimSpace(intent.Model))
	intent.Model = strings.TrimSpace(intent.Model)
	intent.Profile.Name = strings.TrimSpace(intent.Profile.Name)
	intent.Requirement.RequiredCapabilities = append([]string(nil), intent.Requirement.RequiredCapabilities...)
	sort.Strings(intent.Requirement.RequiredCapabilities)
	if model == "" {
		model = strings.TrimSpace(intent.PreferredModelName())
	}
	if model == "" {
		parts := []string{
			strings.ToLower(strings.TrimSpace(intent.Requirement.TaskType)),
			strings.Join(intent.Requirement.RequiredCapabilities, ","),
		}
		model = "requirements:" + strings.Join(parts, "|")
	}
	if model == "requirements:|" {
		return "", errors.New("shard intent requires a model or task requirement")
	}
	intent.Model = strings.TrimSpace(intent.Model)
	if intent.ID == "" {
		intent.ID = strings.ToLower(model)
	}
	intent.State = normalizeIntentState(intent.State)
	normalizeIntentPolicy(&intent.Policy)
	return strings.ToLower(strings.TrimSpace(intent.ID)), nil
}

func (intent ShardIntent) PreferredModelName() string {
	if intent.Requirement.PreferredModel != "" {
		return intent.Requirement.PreferredModel
	}
	return intent.Profile.Name
}

func normalizeIntentState(state ShardIntentState) ShardIntentState {
	if state == "" {
		return ShardIntentPending
	}
	return state
}

func normalizeIntentPolicy(policy *ShardIntentPolicy) {
	if policy.MaxNodes <= 0 {
		policy.MaxNodes = 4
	}
	if policy.IdleTimeoutSeconds <= 0 {
		policy.IdleTimeoutSeconds = int(ShardIntentDefaultIdle / time.Second)
	}
	if policy.MaxColdStartSeconds <= 0 {
		policy.MaxColdStartSeconds = 600
	}
	if policy.MaxRepairAttempts <= 0 {
		policy.MaxRepairAttempts = 5
	}
	for i := range policy.AllowedModes {
		policy.AllowedModes[i] = shard.Mode(strings.TrimSpace(string(policy.AllowedModes[i])))
	}
}

func mergeShardIntent(existing, requested ShardIntent) ShardIntent {
	merged := existing
	merged.UpdatedAt = requested.UpdatedAt
	merged.LastUsedAt = requested.LastUsedAt
	if requested.Profile.Name != "" {
		merged.Profile = requested.Profile
	}
	if requested.Model != "" {
		merged.Model = requested.Model
	}
	if len(requested.Requirement.RequiredCapabilities) > 0 {
		merged.Requirement = requested.Requirement
	}
	return merged
}

func intentAllowsMode(intent ShardIntent, mode shard.Mode) bool {
	if len(intent.Policy.AllowedModes) == 0 {
		return true
	}
	for _, allowed := range intent.Policy.AllowedModes {
		if strings.EqualFold(string(allowed), string(mode)) {
			return true
		}
	}
	return false
}
