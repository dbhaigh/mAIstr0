package orchestrator

import (
	"github.com/maistr0/maistr0/internal/shard"
	"github.com/maistr0/maistr0/internal/shardgroup"
)

type (
	ShardGroupState          = shardgroup.ShardGroupState
	ShardGroup               = shardgroup.ShardGroup
	ShardGroupMember         = shardgroup.ShardGroupMember
	CreateShardGroupRequest  = shardgroup.CreateShardGroupRequest
	ShardGroupStore          = shardgroup.ShardGroupStore
	ShardNodeRegistry        = shardgroup.ShardNodeRegistry
	ManagedEngineControl     = shardgroup.ManagedEngineControl
	ShardCapacityReservation = shardgroup.ShardCapacityReservation
	ShardCapacityReserver    = shardgroup.ShardCapacityReserver
	ShardPlanner             = shardgroup.ShardPlanner
	ShardManager             = shardgroup.ShardManager
	ShardMembershipRequest   = shardgroup.ShardMembershipRequest
	ShardIntentState         = shardgroup.ShardIntentState
	ShardIntent              = shardgroup.ShardIntent
	ShardIntentPolicy        = shardgroup.ShardIntentPolicy
	ShardIntentStore         = shardgroup.ShardIntentStore
	ShardProvisioner         = shardgroup.ShardProvisioner
	ShardReconciler          = shardgroup.ShardReconciler
)

const (
	ShardGroupPlanning        = shardgroup.ShardGroupPlanning
	ShardGroupStartingWorkers = shardgroup.ShardGroupStartingWorkers
	ShardGroupStartingHead    = shardgroup.ShardGroupStartingHead
	ShardGroupReady           = shardgroup.ShardGroupReady
	ShardGroupDegraded        = shardgroup.ShardGroupDegraded
	ShardGroupFailed          = shardgroup.ShardGroupFailed
	ShardGroupStopping        = shardgroup.ShardGroupStopping
	ShardGroupStopped         = shardgroup.ShardGroupStopped

	ShardIntentReady     = shardgroup.ShardIntentReady
	ShardIntentRepairing = shardgroup.ShardIntentRepairing
	ShardIntentFailed    = shardgroup.ShardIntentFailed
	ShardIntentEvicted   = shardgroup.ShardIntentEvicted

	managedShardSafetyMarginMB = shardgroup.ManagedSafetyMarginMB
	shardDegradedRequestGrace  = shardgroup.DegradedRequestGrace
)

var (
	errShardGroupInvalid       = shardgroup.ErrGroupInvalid
	errShardGroupConflict      = shardgroup.ErrGroupConflict
	errShardGroupUnavailable   = shardgroup.ErrGroupUnavailable
	errShardGroupOperation     = shardgroup.ErrGroupOperation
	errShardGroupNotFound      = shardgroup.ErrGroupNotFound
	errShardGroupDegraded      = shardgroup.ErrGroupDegraded
	errShardModelNotDeployable = shardgroup.ErrModelNotDeployable
)

func NewShardManager(
	store ShardGroupStore,
	registry ShardNodeRegistry,
	engines ManagedEngineControl,
	capacity ShardCapacityReserver,
	planner ShardPlanner,
) (*ShardManager, error) {
	return shardgroup.NewShardManager(store, registry, engines, capacity, planner)
}

func NewShardReconciler(
	store ShardIntentStore,
	groups *ShardManager,
	provisioner ShardProvisioner,
) (*ShardReconciler, error) {
	return shardgroup.NewShardReconciler(store, groups, provisioner)
}

func shardPlanNetworkWarnings(plan shard.ShardPlan, candidates []shard.CandidateNode) ([]string, error) {
	return shardgroup.PlanNetworkWarnings(plan, candidates)
}
