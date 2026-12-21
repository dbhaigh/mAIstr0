package testutil

import (
	"runtime"
	"runtime/metrics"
	"testing"
	"time"
)

const (
	heapObjectsMetric = "/memory/classes/heap/objects:bytes"
	gcCyclesMetric    = "/gc/cycles/total:gc-cycles"
)

// HeapUsage is the heap cost of one operation, relative to the live heap
// before it started.
type HeapUsage struct {
	// Peak is the highest sampled heap object size, including garbage that
	// has not been swept, because that is what the process must hold.
	Peak uint64
	// Retained is the live heap still reachable from the operation's result
	// after a full collection.
	Retained uint64
}

// MeasureHeap runs op once after a full collection and samples the heap until
// op returns. Call it outside the timed benchmark loop: the sampler adds work.
//
// Each measurement point collects twice so that sync.Pool victim caches, such
// as encoding/json's encode buffers, do not carry one stage's garbage into the
// next stage's baseline.
func MeasureHeap(op func() any) HeapUsage {
	collect()
	base := readUint64(heapObjectsMetric)
	stop := make(chan struct{})
	peaks := make(chan uint64, 1)
	go func() {
		peak := base
		ticker := time.NewTicker(200 * time.Microsecond)
		defer ticker.Stop()
		for {
			peak = max(peak, readUint64(heapObjectsMetric))
			select {
			case <-stop:
				peaks <- peak
				return
			case <-ticker.C:
			}
		}
	}()
	var peak uint64
	result := func() any {
		defer func() {
			close(stop)
			peak = <-peaks
		}()
		return op()
	}()
	peak = max(peak, readUint64(heapObjectsMetric))
	collect()
	retained := readUint64(heapObjectsMetric)
	runtime.KeepAlive(result)
	return HeapUsage{Peak: saturatingSub(peak, base), Retained: saturatingSub(retained, base)}
}

func collect() {
	runtime.GC()
	runtime.GC()
}

// Report records the usage as MiB-per-operation benchmark metrics.
func (u HeapUsage) Report(b *testing.B) {
	b.Helper()
	b.ReportMetric(float64(u.Peak)/(1<<20), "peak-MiB")
	b.ReportMetric(float64(u.Retained)/(1<<20), "retained-MiB")
}

// GCCount accumulates completed collections while it runs. Like the benchmark
// timer, it can be stopped around per-operation setup.
type GCCount struct {
	started uint64
	cycles  uint64
	running bool
}

// Start begins or resumes counting.
func (c *GCCount) Start() {
	if !c.running {
		c.started, c.running = readUint64(gcCyclesMetric), true
	}
}

// Stop pauses counting.
func (c *GCCount) Stop() {
	if c.running {
		c.cycles += readUint64(gcCyclesMetric) - c.started
		c.running = false
	}
}

// Report stops counting and records collections per benchmark operation.
func (c *GCCount) Report(b *testing.B) {
	b.Helper()
	c.Stop()
	if b.N > 0 {
		b.ReportMetric(float64(c.cycles)/float64(b.N), "gcs/op")
	}
}

func readUint64(name string) uint64 {
	sample := []metrics.Sample{{Name: name}}
	metrics.Read(sample)
	return sample[0].Value.Uint64()
}

func saturatingSub(value, base uint64) uint64 {
	if value < base {
		return 0
	}
	return value - base
}
