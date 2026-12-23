package shardgroup

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/maistr0/maistr0/internal/scheduler"
	"github.com/maistr0/maistr0/internal/shard"
)

// ShardIntentState is the last reconciled condition of a managed deployment.
type ShardIntentState string

const (
	ShardIntentReady     ShardIntentState = "ready"
	ShardIntentRepairing ShardIntentState = "repairing"
	ShardIntentFailed    ShardIntentState = "failed"
	ShardIntentEvicted   ShardIntentState = "evicted"
)

const (
	shardIntentDefaultIdle    = 15 * time.Minute
	shardDemandColdStartLimit = 10 * time.Minute
	shardDemandInitialBackoff = 10 * time.Second
	shardDemandMaximumBackoff = 5 * time.Minute
	// shardDemandBackoffEntries bounds memory held for failed demand, whose
	// keys can come from client-supplied model names.
	shardDemandBackoffEntries = 256
	shardIntentFailureBytes   = 2048
)

const DegradedRequestGrace = shardDegradedRequestGrace

var (
	// errShardModelNotDeployable reports that the reconciler has no way to
	// deploy a requested model. Callers keep their ordinary unknown-model
	// response.
	errShardModelNotDeployable = errors.New("model has no local deployment source")
	errShardDemandBackoff      = errors.New("automatic deployment is backing off")
	ErrModelNotDeployable      = errShardModelNotDeployable
)

// ShardIntent is the durable desired state for one deployment the reconciler
// manages: one it created for demand, or one an operator created with
// auto_manage. Other operator-created groups have no intent and keep their
// manual lifecycle. An intent records model metadata only; it never holds
// prompts or generated content.
type ShardIntent struct {
	ID           string             `json:"id"`
	Model        string             `json:"model"`
	Profile      shard.ModelProfile `json:"profile"`
	Mode         shard.Mode         `json:"mode"`
	HeadNodeID   string             `json:"head_node_id,omitempty"`
	HeadEngineID string             `json:"head_engine_id,omitempty"`
	// CatalogOnly marks a vLLM deployment that was first created from node
	// model reports. It is planned again only through those reports, so a
	// replacement never selects a node that would have to download weights.
	CatalogOnly  bool              `json:"catalog_only,omitempty"`
	Policy       ShardIntentPolicy `json:"policy"`
	State        ShardIntentState  `json:"state"`
	DeploymentID string            `json:"deployment_id,omitempty"`
	Generation   uint64            `json:"generation"`
	CreatedAt    time.Time         `json:"created_at"`
	UpdatedAt    time.Time         `json:"updated_at"`
	Failure      string            `json:"failure,omitempty"`
}

type ShardIntentPolicy struct {
	AutoRepair         bool `json:"auto_repair"`
	AutoEvict          bool `json:"auto_evict"`
	IdleTimeoutSeconds int  `json:"idle_timeout_seconds,omitempty"`
}

// ShardIntentStore persists serialized intents keyed by lower-cased model name.
type ShardIntentStore interface {
	SaveShardIntent(model string, intent []byte) error
	ShardIntents() ([][]byte, error)
	DeleteShardIntent(model string) error
}

// shardProvisioner makes models available for demand. Each method returns the
// managed shard group it created, or a zero group when none was needed.
type ShardProvisioner interface {
	ProvisionRequirement(context.Context, scheduler.Subtask) (ShardGroup, error)
	ProvisionLocalModel(context.Context, string) (ShardGroup, error)
}

type shardDemandFlight struct {
	done chan struct{}
	err  error // Written before done is closed.
}

type shardDemandBackoff struct {
	failures int
	until    time.Time
	cause    error
}

type shardDemandBackoffError struct {
	cause      error
	retryAfter time.Duration
}

func (e *shardDemandBackoffError) Error() string {
	return fmt.Sprintf("%v (automatic deployment is backing off; retry in %s)",
		e.cause, e.retryAfter.Round(time.Second))
}

func (e *shardDemandBackoffError) Unwrap() error { return e.cause }

func (e *shardDemandBackoffError) Is(target error) bool { return target == errShardDemandBackoff }

// ShardReconciler deduplicates demand for models, deploys models for it, and
// keeps the deployments it manages repaired and evicted when idle. Engine
// differences between llama.cpp RPC and vLLM stay inside [ShardManager].
type ShardReconciler struct {
	// mu protects intents, wanted, flights, and backoff. It is never held
	// across a store, shard-manager, or provisioner call.
	mu sync.Mutex
	// persistMu serializes store writes. Lock order is persistMu, then mu.
	persistMu sync.Mutex
	intents   map[string]ShardIntent
	// wanted records the last explicit demand per intent. It is process-local:
	// use never causes a store write.
	wanted      map[string]time.Time
	flights     map[string]*shardDemandFlight
	backoff     map[string]shardDemandBackoff
	store       ShardIntentStore
	groups      *ShardManager
	provisioner ShardProvisioner
	now         func() time.Time
}

// NewShardReconciler restores persisted intents. A nil store keeps intents in
// memory only.
func NewShardReconciler(store ShardIntentStore, groups *ShardManager, provisioner ShardProvisioner) (*ShardReconciler, error) {
	if groups == nil || provisioner == nil {
		return nil, errors.New("shard reconciler requires a shard manager and a provisioner")
	}
	reconciler := &ShardReconciler{
		intents: make(map[string]ShardIntent), wanted: make(map[string]time.Time),
		flights: make(map[string]*shardDemandFlight), backoff: make(map[string]shardDemandBackoff),
		store: store, groups: groups, provisioner: provisioner, now: time.Now,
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
		// The first intent schema also recorded every operator-created group
		// and demand that was never deployed; neither is tracked any longer.
		var legacy struct {
			Policy struct {
				Protected bool `json:"protected"`
			} `json:"policy"`
		}
		_ = json.Unmarshal(payload, &legacy)
		group, deployed := groups.Get(intent.DeploymentID)
		if intent.Mode == "" && deployed {
			intent.Mode, intent.Profile = group.Mode, group.Model
		}
		key := shardIntentKey(intent.Model)
		if legacy.Policy.Protected || key == "" || intent.Profile.LayerCount <= 0 ||
			(intent.Mode != shard.ModeLlamaCPPRPC && intent.Mode != shard.ModeVLLMMP) {
			if intent.ID != "" {
				if err := store.DeleteShardIntent(intent.ID); err != nil {
					return nil, fmt.Errorf("remove obsolete shard intent: %w", err)
				}
			}
			continue
		}
		if intent.ID != key {
			if intent.ID != "" {
				if err := store.DeleteShardIntent(intent.ID); err != nil {
					return nil, fmt.Errorf("rekey shard intent: %w", err)
				}
			}
			intent.ID = key
		}
		if intent.Policy.IdleTimeoutSeconds <= 0 {
			intent.Policy.IdleTimeoutSeconds = int(shardIntentDefaultIdle / time.Second)
		}
		if !deployed && intent.DeploymentID != "" {
			intent.DeploymentID, intent.State = "", ShardIntentEvicted
		}
		reconciler.intents[key] = intent
		// Every deployment receives a full idle window after a restart.
		reconciler.wanted[key] = reconciler.now()
	}
	return reconciler, nil
}

func shardIntentKey(model string) string {
	return strings.ToLower(strings.TrimSpace(model))
}

func shardRequirementKey(subtask scheduler.Subtask) string {
	capabilities := make([]string, 0, len(subtask.RequiredCapabilities))
	for _, capability := range subtask.RequiredCapabilities {
		capabilities = append(capabilities, strings.ToLower(strings.TrimSpace(capability)))
	}
	sort.Strings(capabilities)
	return fmt.Sprintf("requirement:%s|%s|%g",
		strings.ToLower(strings.TrimSpace(subtask.TaskType)), strings.Join(capabilities, ","), subtask.MinModelSizeGB)
}

// Intents returns an ID-sorted copy of the managed deployments.
func (r *ShardReconciler) Intents() []ShardIntent {
	r.mu.Lock()
	intents := make([]ShardIntent, 0, len(r.intents))
	for _, intent := range r.intents {
		intents = append(intents, intent)
	}
	r.mu.Unlock()
	sort.Slice(intents, func(i, j int) bool { return intents[i].ID < intents[j].ID })
	return intents
}

// EnsureRequirement makes some model that satisfies subtask schedulable.
// Concurrent callers with the same requirement share one attempt, and a
// failed attempt is not repeated until its backoff expires.
func (r *ShardReconciler) EnsureRequirement(ctx context.Context, subtask scheduler.Subtask) error {
	return r.demand(ctx, shardRequirementKey(subtask), func(ctx context.Context) error {
		created, err := r.provisioner.ProvisionRequirement(ctx, subtask)
		return errors.Join(err, r.Manage(created))
	})
}

// EnsureModel makes the named model servable when the reconciler can deploy
// it: it restarts or redeploys a deployment it manages, or loads matching
// weights that are already on an idle node. It never downloads.
// errShardModelNotDeployable means the model is simply unknown here.
func (r *ShardReconciler) EnsureModel(ctx context.Context, model string) error {
	key := shardIntentKey(model)
	if key == "" {
		return errShardModelNotDeployable
	}
	r.mu.Lock()
	if _, managed := r.intents[key]; managed {
		r.wanted[key] = r.now()
	}
	r.mu.Unlock()
	return r.ensureModel(ctx, key, model)
}

func (r *ShardReconciler) ensureModel(ctx context.Context, key, model string) error {
	return r.demand(ctx, "model:"+key, func(ctx context.Context) error {
		return r.reconcileModel(ctx, key, model)
	})
}

func (r *ShardReconciler) demand(ctx context.Context, key string, run func(context.Context) error) error {
	for {
		r.mu.Lock()
		if wait, ok := r.backoff[key]; ok {
			if remaining := wait.until.Sub(r.now()); remaining > 0 {
				r.mu.Unlock()
				return &shardDemandBackoffError{cause: wait.cause, retryAfter: remaining}
			}
		}
		if flight := r.flights[key]; flight != nil {
			r.mu.Unlock()
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-flight.done:
			}
			if ctx.Err() == nil &&
				(errors.Is(flight.err, context.Canceled) || errors.Is(flight.err, context.DeadlineExceeded)) {
				// The caller that led the attempt went away; lead a new one.
				continue
			}
			return flight.err
		}
		flight := &shardDemandFlight{done: make(chan struct{})}
		r.flights[key] = flight
		r.mu.Unlock()

		runCtx, cancel := context.WithTimeout(ctx, shardDemandColdStartLimit)
		err := run(runCtx)
		cancel()

		r.mu.Lock()
		delete(r.flights, key)
		switch {
		case err == nil:
			delete(r.backoff, key)
		case ctx.Err() != nil:
			// A departed caller says nothing about whether deployment can work.
		default:
			r.recordBackoffLocked(key, err)
		}
		flight.err = err
		close(flight.done)
		r.mu.Unlock()
		return err
	}
}

func (r *ShardReconciler) recordBackoffLocked(key string, cause error) {
	entry, exists := r.backoff[key]
	if !exists && len(r.backoff) >= shardDemandBackoffEntries {
		oldest := ""
		for candidate, value := range r.backoff {
			if oldest == "" || value.until.Before(r.backoff[oldest].until) {
				oldest = candidate
			}
		}
		delete(r.backoff, oldest)
	}
	entry.failures++
	if errors.Is(cause, errShardModelNotDeployable) {
		// Weights may be added to a node at any time; keep this a short
		// negative cache rather than a growing penalty.
		entry.failures = 1
	}
	delay := shardDemandMaximumBackoff
	if shift := entry.failures - 1; shift < 8 {
		delay = min(shardDemandInitialBackoff<<shift, shardDemandMaximumBackoff)
	}
	entry.until, entry.cause = r.now().Add(delay), cause
	r.backoff[key] = entry
}

func (r *ShardReconciler) reconcileModel(ctx context.Context, key, model string) error {
	r.mu.Lock()
	intent, managed := r.intents[key]
	r.mu.Unlock()
	if !managed {
		if group, found := r.groups.GroupForModel(model); found {
			if group.State == ShardGroupReady {
				return nil
			}
			return fmt.Errorf("%w: the shard group for model %q is %s and is managed manually",
				errShardGroupUnavailable, model, group.State)
		}
		created, err := r.provisioner.ProvisionLocalModel(ctx, model)
		// A vLLM group can come from here only through node model reports.
		return errors.Join(err, r.manage(created, created.Mode == shard.ModeVLLMMP))
	}
	group, deployed := r.groups.Get(intent.DeploymentID)
	switch {
	case !deployed:
		return r.redeploy(ctx, key)
	case group.State == ShardGroupReady:
		return r.markReady(key, group)
	case group.State == ShardGroupFailed:
		return r.repair(ctx, key, group)
	default:
		// Stopped is an operator decision; other states are in transition.
		return fmt.Errorf("%w: the shard group for model %q is %s", errShardGroupUnavailable, model, group.State)
	}
}

// repair restarts a failed deployment in place, keeping its ID and placement.
// If that placement no longer starts, the deployment is planned again on the
// nodes that are available now.
func (r *ShardReconciler) repair(ctx context.Context, key string, group ShardGroup) error {
	if err := r.update(key, func(intent *ShardIntent) {
		intent.State, intent.Failure = ShardIntentRepairing, ""
	}); err != nil {
		return err
	}
	started, err := r.groups.Start(ctx, group.ID)
	if err == nil && started.State == ShardGroupReady {
		return r.markReady(key, started)
	}
	if err == nil {
		err = fmt.Errorf("shard group %s is %s after restart", group.ID, started.State)
	}
	err = fmt.Errorf("restart shard group %s in place: %w", group.ID, err)
	if ctx.Err() != nil || errors.Is(err, errShardGroupOperation) || errors.Is(err, errShardGroupNotFound) {
		return r.markFailed(key, err)
	}
	if deleteErr := r.groups.Delete(ctx, group.ID); deleteErr != nil {
		return r.markFailed(key, errors.Join(err, deleteErr))
	}
	if updateErr := r.update(key, func(intent *ShardIntent) { intent.DeploymentID = "" }); updateErr != nil {
		return errors.Join(err, updateErr)
	}
	if redeployErr := r.redeploy(ctx, key); redeployErr != nil {
		return errors.Join(err, redeployErr)
	}
	return nil
}

// redeploy plans the intent's model afresh on the nodes available now.
func (r *ShardReconciler) redeploy(ctx context.Context, key string) error {
	r.mu.Lock()
	intent, managed := r.intents[key]
	r.mu.Unlock()
	if !managed {
		return errShardGroupNotFound
	}
	request := CreateShardGroupRequest{Model: intent.Profile, Mode: intent.Mode}
	headReachable := false
	if intent.Mode == shard.ModeLlamaCPPRPC && intent.HeadNodeID != "" {
		if node, ok := r.groups.registry.Get(intent.HeadNodeID); ok && node.Healthy {
			// The weights are configured on the original head; keep it and
			// let the planner choose the workers.
			request.HeadNodeID, request.HeadEngineID = intent.HeadNodeID, intent.HeadEngineID
			headReachable = true
		}
	}
	var (
		group ShardGroup
		err   error
	)
	if (intent.Mode == shard.ModeLlamaCPPRPC && !headReachable) || (intent.Mode == shard.ModeVLLMMP && intent.CatalogOnly) {
		// The head is gone, or the deployment may only use nodes that report
		// the model; another idle node may hold the same weights.
		group, err = r.provisioner.ProvisionLocalModel(ctx, intent.Model)
		if err == nil && group.ID == "" {
			// ProvisionLocalModel succeeded but returned no group ID; fall back
			// to whatever group is registered for this model. A missing group
			// here means provisioning was a no-op and the deployment will fail
			// readiness below, so the error is safe to ignore.
			group, _ = r.groups.GroupForModel(intent.Model)
		}
	} else {
		group, err = r.groups.Create(ctx, request)
	}
	if err == nil && group.State != ShardGroupReady {
		err = fmt.Errorf("deployment did not become ready (state %q)", group.State)
	}
	if err != nil {
		if current, exists := r.groups.Get(group.ID); exists && current.State == ShardGroupFailed {
			// Track the failed record so the next attempt restarts it in
			// place instead of leaving another record behind.
			if updateErr := r.update(key, func(intent *ShardIntent) { intent.DeploymentID = group.ID }); updateErr != nil {
				err = errors.Join(err, updateErr)
			}
		}
		if errors.Is(err, errShardModelNotDeployable) {
			// The model is known here; do not report it as an unknown model.
			err = errors.New("no reachable idle node holds the model weights")
		}
		return r.markFailed(key, fmt.Errorf("deploy model %q: %w", intent.Model, err))
	}
	return r.manage(group, intent.CatalogOnly && group.Mode == shard.ModeVLLMMP)
}

// Manage places a ready deployment under the reconciler: it is repaired after
// failure, evicted when idle, and redeployed on demand. A zero or unready
// group is ignored.
func (r *ShardReconciler) Manage(group ShardGroup) error {
	return r.manage(group, false)
}

// manage is Manage with catalogOnly recorded on the intent.
func (r *ShardReconciler) manage(group ShardGroup, catalogOnly bool) error {
	key := shardIntentKey(group.Model.Name)
	if group.ID == "" || group.State != ShardGroupReady || key == "" {
		return nil
	}
	now := r.now()
	intent := ShardIntent{
		ID: key, Model: group.Model.Name, Profile: group.Model, Mode: group.Mode,
		CatalogOnly: catalogOnly,
		Policy: ShardIntentPolicy{
			AutoRepair: true, AutoEvict: true,
			IdleTimeoutSeconds: int(shardIntentDefaultIdle / time.Second),
		},
		State: ShardIntentReady, DeploymentID: group.ID, Generation: 1,
		CreatedAt: now.UTC(), UpdatedAt: now.UTC(),
	}
	for _, member := range group.Members {
		if member.Role == "head" {
			intent.HeadNodeID, intent.HeadEngineID = member.NodeID, member.EngineID
			break
		}
	}
	r.mu.Lock()
	if previous, exists := r.intents[key]; exists {
		intent.CreatedAt, intent.Policy = previous.CreatedAt, previous.Policy
		intent.Generation = previous.Generation
		if previous.DeploymentID != group.ID {
			intent.Generation++
		}
	}
	r.intents[key] = intent
	r.wanted[key] = now
	r.mu.Unlock()
	return r.persist(key)
}

func (r *ShardReconciler) markReady(key string, group ShardGroup) error {
	return r.update(key, func(intent *ShardIntent) {
		if intent.State == ShardIntentReady && intent.DeploymentID == group.ID {
			return
		}
		intent.State, intent.DeploymentID, intent.Failure = ShardIntentReady, group.ID, ""
	})
}

func (r *ShardReconciler) markFailed(key string, cause error) error {
	reason := cause.Error()
	if len(reason) > shardIntentFailureBytes {
		reason = reason[:shardIntentFailureBytes]
	}
	return errors.Join(cause, r.update(key, func(intent *ShardIntent) {
		intent.State, intent.Failure = ShardIntentFailed, reason
	}))
}

// Sweep evicts idle managed deployments and repairs failed ones. A repair can
// take as long as a model load, so the caller must not run Sweep on a loop
// that has other duties.
func (r *ShardReconciler) Sweep(ctx context.Context) error {
	now := r.now()
	r.mu.Lock()
	for key, entry := range r.backoff {
		// A quiet period forgives earlier failures.
		if now.Sub(entry.until) > shardDemandMaximumBackoff {
			delete(r.backoff, key)
		}
	}
	r.mu.Unlock()

	var result error
	for _, intent := range r.Intents() {
		if ctx.Err() != nil {
			return errors.Join(result, ctx.Err())
		}
		group, deployed := r.groups.Get(intent.DeploymentID)
		if !deployed && intent.DeploymentID != "" {
			// Removed outside the reconciler; keep the profile so demand for
			// the model can deploy it again.
			result = errors.Join(result, r.markEvicted(intent.ID))
			continue
		}
		failed := intent.State == ShardIntentFailed || (deployed && group.State == ShardGroupFailed)
		if intent.Policy.AutoEvict && r.idle(intent, group, deployed, now) {
			if !deployed {
				if failed {
					result = errors.Join(result, r.markEvicted(intent.ID))
				}
				continue
			}
			if (group.State != ShardGroupReady && group.State != ShardGroupFailed) || r.groups.RequestInFlight(group.ID) {
				continue
			}
			if err := r.groups.Delete(ctx, group.ID); err != nil {
				if !errors.Is(err, errShardGroupOperation) {
					result = errors.Join(result, fmt.Errorf("evict idle shard group %s: %w", group.ID, err))
				}
				continue
			}
			result = errors.Join(result, r.markEvicted(intent.ID))
			continue
		}
		if failed && intent.Policy.AutoRepair {
			if err := r.ensureModel(ctx, intent.ID, intent.Model); err != nil && !errors.Is(err, errShardDemandBackoff) {
				result = errors.Join(result, err)
			}
		}
	}
	return result
}

func (r *ShardReconciler) idle(intent ShardIntent, group ShardGroup, deployed bool, now time.Time) bool {
	limit := time.Duration(intent.Policy.IdleTimeoutSeconds) * time.Second
	if limit <= 0 {
		limit = shardIntentDefaultIdle
	}
	r.mu.Lock()
	last := r.wanted[intent.ID]
	busy := r.flights["model:"+intent.ID] != nil
	r.mu.Unlock()
	if deployed {
		if used, known := r.groups.LastActivity(group.ID); known && used.After(last) {
			last = used
		}
	}
	return !busy && now.Sub(last) >= limit
}

func (r *ShardReconciler) markEvicted(key string) error {
	r.mu.Lock()
	delete(r.backoff, "model:"+key)
	r.mu.Unlock()
	return r.update(key, func(intent *ShardIntent) {
		intent.State, intent.DeploymentID, intent.Failure = ShardIntentEvicted, "", ""
	})
}

// DeleteDeployment deletes a group at an operator's request and stops
// managing it, so the reconciler does not bring it back.
func (r *ShardReconciler) DeleteDeployment(ctx context.Context, groupID string) error {
	if err := r.groups.Delete(ctx, groupID); err != nil {
		return err
	}
	r.persistMu.Lock()
	defer r.persistMu.Unlock()
	r.mu.Lock()
	key := ""
	for candidate, intent := range r.intents {
		if intent.DeploymentID == groupID {
			key = candidate
			break
		}
	}
	delete(r.intents, key)
	delete(r.wanted, key)
	delete(r.backoff, "model:"+key)
	r.mu.Unlock()
	if key == "" || r.store == nil {
		return nil
	}
	if err := r.store.DeleteShardIntent(key); err != nil {
		return fmt.Errorf("delete shard intent %s: %w", key, err)
	}
	return nil
}

func (r *ShardReconciler) update(key string, change func(*ShardIntent)) error {
	r.mu.Lock()
	intent, ok := r.intents[key]
	if !ok {
		r.mu.Unlock()
		return nil
	}
	before := intent
	change(&intent)
	if intent == before {
		r.mu.Unlock()
		return nil
	}
	intent.UpdatedAt = r.now().UTC()
	r.intents[key] = intent
	r.mu.Unlock()
	return r.persist(key)
}

func (r *ShardReconciler) persist(key string) error {
	if r.store == nil {
		return nil
	}
	r.persistMu.Lock()
	defer r.persistMu.Unlock()
	r.mu.Lock()
	intent, ok := r.intents[key]
	r.mu.Unlock()
	if !ok {
		return nil
	}
	payload, err := json.Marshal(intent)
	if err != nil {
		return fmt.Errorf("encode shard intent: %w", err)
	}
	if err := r.store.SaveShardIntent(key, payload); err != nil {
		return fmt.Errorf("persist shard intent %s: %w", key, err)
	}
	return nil
}
