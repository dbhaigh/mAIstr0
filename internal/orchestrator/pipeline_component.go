package orchestrator

// pipelineComponent groups the sharded-model pipeline machinery — persisted
// plan storage, per-model plan locking, admission gating, and per-stage
// transfer metrics — behind one component owned by [Server]. The execution
// and HTTP-serving logic stays in pipeline_dispatch.go and
// pipeline_dashboard.go as [Server] methods; this component only owns the
// pipeline state so the subsystem can later move behind a narrow port without
// changing request paths or the persisted plan format.
type pipelineComponent struct {
	plans    *pipelinePlanStore
	locker   *pipelinePlanLocker
	metrics  *pipelineStageMetrics
	requests *pipelineRequestGate
}

func newPipelineComponent(
	plans *pipelinePlanStore,
	locker *pipelinePlanLocker,
	metrics *pipelineStageMetrics,
	requests *pipelineRequestGate,
) *pipelineComponent {
	return &pipelineComponent{
		plans:    plans,
		locker:   locker,
		metrics:  metrics,
		requests: requests,
	}
}
