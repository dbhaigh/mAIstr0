package shardgroup

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/maistr0/maistr0/internal/shard"
)

func TestShardGroupModelMismatchBlocksLaunchAndDegradesRunningGroup(t *testing.T) {
	m, _, engines, capacity, _ := newTestShardManager(t, "")
	engines.modelError = errors.New("head configured for gemma, expected llama")
	group, err := m.Create(context.Background(), testShardRequest())
	if err == nil || group.State != ShardGroupFailed || len(engines.events) != 0 || capacity.releases != 1 {
		t.Fatalf("mismatched launch=%+v err=%v events=%v", group, err, engines.events)
	}
	engines.modelError = nil
	group, err = m.Start(context.Background(), group.ID)
	if err != nil {
		t.Fatal(err)
	}
	wantMembers := append([]ShardGroupMember(nil), group.Members...)
	engines.modelError = errors.New("head configured for wrong weights")
	if err := m.CheckHealth(context.Background()); err == nil {
		t.Fatal("health check accepted incorrect weights")
	}
	current, _ := m.Get(group.ID)
	if current.State != ShardGroupDegraded || !reflect.DeepEqual(current.Members, wantMembers) {
		t.Fatalf("mismatched runtime not degraded: %+v", current)
	}
}

func TestShardGroupRecoveryRejectsReconfiguredHead(t *testing.T) {
	manager, registry, engines, _, store := newTestShardManager(t, "")
	group, err := manager.Create(context.Background(), testShardRequest())
	if err != nil {
		t.Fatal(err)
	}

	engines.modelError = errors.New("expected llama, head configured for gemma")
	recovered, err := NewShardManager(store, registry, engines, &testShardCapacity{}, testShardPlanner)
	if err != nil {
		t.Fatal(err)
	}
	if err := recovered.Recover(context.Background()); err == nil {
		t.Fatal("recovery accepted a different head model")
	}
	current, _ := recovered.Get(group.ID)
	if current.State != ShardGroupFailed || !strings.Contains(current.Error, "head configured for gemma") {
		t.Fatalf("recovered mismatched group: %+v", current)
	}
}

func TestShardModelMetadataMustMatch(t *testing.T) {
	expected := testShardRequest().Model
	expected.Name, expected.Architecture = "llama", "llama"
	expected.FileSizeBytes, expected.VocabSize = 1000, 1024
	for _, test := range []struct {
		name   string
		change func(*shard.ModelProfile)
	}{
		{"name", func(p *shard.ModelProfile) { p.Name = "gemma" }},
		{"architecture", func(p *shard.ModelProfile) { p.Architecture = "gemma4" }},
		{"layers", func(p *shard.ModelProfile) { p.LayerCount++ }},
		{"hidden", func(p *shard.ModelProfile) { p.HiddenSize++ }},
		{"heads", func(p *shard.ModelProfile) { p.KVHeads++ }},
		{"head dimension", func(p *shard.ModelProfile) { p.HeadDim++ }},
		{"file size", func(p *shard.ModelProfile) { p.FileSizeBytes++ }},
		{"quantization", func(p *shard.ModelProfile) { p.Quantization = "f16" }},
		{"vocabulary", func(p *shard.ModelProfile) { p.VocabSize++ }},
	} {
		t.Run(test.name, func(t *testing.T) {
			actual := expected
			test.change(&actual)
			if ModelMatches(expected, actual) {
				t.Fatal("mismatched weights accepted")
			}
		})
	}
	if !ModelMatches(expected, expected) {
		t.Fatal("matching profile rejected")
	}
}
