import assert from "node:assert/strict";
import test from "node:test";
import { dashboardSnapshot } from "./src/shared/snapshot.js";

function eventStream(options = {}) {
  const sources = [];
  const snapshots = [];
  const errors = [];
  const connectionChanges = [];
  const frames = [];
  class FakeEventSource {
    constructor(url) {
      this.url = url;
      this.readyState = 0;
      this.listeners = new Map();
      sources.push(this);
    }

    addEventListener(name, callback) {
      this.listeners.set(name, callback);
    }

    close() {
      this.readyState = 2;
    }

    open() {
      this.readyState = 1;
      this.onopen();
    }

    emit(name, event) {
      this.listeners.get(name)?.(event);
    }
  }

  let now = 0;
  let nextTimerID = 0;
  const timers = new Map();
  const schedule = (callback, delay, interval = 0) => {
    const id = ++nextTimerID;
    timers.set(id, { callback, due: now + delay, interval });
    return id;
  };
  const clear = (id) => timers.delete(id);
  const advance = (duration) => {
    const target = now + duration;
    while (true) {
      let nextID = null;
      let nextTimer = null;
      for (const [id, timer] of timers) {
        if (timer.due <= target && (!nextTimer || timer.due < nextTimer.due)) {
          nextID = id;
          nextTimer = timer;
        }
      }
      if (!nextTimer) break;
      now = nextTimer.due;
      if (nextTimer.interval > 0) nextTimer.due += nextTimer.interval;
      else timers.delete(nextID);
      nextTimer.callback();
    }
    now = target;
  };
  const connection = dashboardSnapshot.connectDashboardEvents((snapshot) => snapshots.push(snapshot), {
    EventSourceImpl: FakeEventSource,
    onError: (error) => errors.push(error),
    onConnectionChange: (connected) => connectionChanges.push(connected),
    setTimeoutImpl: (callback, delay) => schedule(callback, delay),
    clearTimeoutImpl: clear,
    setIntervalImpl: (callback, delay) => schedule(callback, delay, delay),
    clearIntervalImpl: clear,
    nowImpl: () => now,
    randomImpl: () => 0.5,
    requestAnimationFrameImpl: (callback) => frames.push(callback),
    ...options,
  });
  return { connection, sources, advance, frames, snapshots, errors, connectionChanges };
}

test("SSE snapshots parse safely and merge live task updates without losing history", () => {
  const { connection, connectionChanges, frames, snapshots, errors } = eventStream();
  const eventSource = connection.currentSource;
  assert.equal(eventSource.url, "/api/events");
  eventSource.open();
  eventSource.onmessage({ data: '{"nodes":[{"id":"node-a"}]}' });
  eventSource.onmessage({ data: "{" });
  eventSource.onerror();
  assert.deepEqual(connectionChanges, [true, false]);
  frames.shift()();
  assert.deepEqual(snapshots, [{ nodes: [{ id: "node-a" }] }]);
  assert.equal(errors.length, 1);
  connection.close();

  const merged = dashboardSnapshot.mergeTaskSnapshot(
    [
      { id: "old", updated_at: "2026-10-16T00:00:00Z" },
      { id: "same", updated_at: "2026-10-16T01:00:00Z", status: "running" },
    ],
    [
      { id: "same", updated_at: "2026-10-16T02:00:00Z", status: "completed" },
      { id: "new", updated_at: "2026-10-16T03:00:00Z" },
    ],
    false,
    true,
  );
  assert.deepEqual(merged.tasks.map((task) => task.id), ["new", "same", "old"]);
  assert.equal(merged.tasks[1].status, "completed");
  assert.equal(merged.fullTaskHistoryLoaded, true);
});

test("SSE reconnects with capped exponential backoff and stops on close", () => {
  const { connection, sources, advance } = eventStream({
    reconnectBaseDelayMs: 1000,
    reconnectMaxDelayMs: 3000,
  });
  sources[0].onerror();
  advance(999);
  assert.equal(sources.length, 1);
  advance(1);
  assert.equal(sources.length, 2);
  sources[1].onerror();
  advance(1999);
  assert.equal(sources.length, 2);
  advance(1);
  assert.equal(sources.length, 3);
  sources[2].onerror();
  advance(2999);
  assert.equal(sources.length, 3);
  advance(1);
  assert.equal(sources.length, 4);

  connection.close();
  advance(10000);
  assert.equal(sources.length, 4);
  assert.equal(sources[3].readyState, 2);
});

test("SSE heartbeat timeout marks a silent connection unavailable", () => {
  const { connection, advance, connectionChanges, errors } = eventStream({
    heartbeatTimeoutMs: 10000,
    heartbeatCheckIntervalMs: 1000,
  });
  const source = connection.currentSource;
  source.open();
  source.emit("heartbeat", { data: "ping" });
  advance(10000);

  assert.deepEqual(connectionChanges, [true, false]);
  assert.equal(source.readyState, 2);
  assert.equal(errors.length, 1);
  assert.match(errors[0].message, /heartbeat timed out/);
  connection.close();
});

test("Snapshot scheduling coalesces frames and skips identical snapshots", () => {
  const frames = [];
  const snapshots = [];
  const scheduler = dashboardSnapshot.createSnapshotScheduler(
    (snapshot) => snapshots.push(snapshot),
    { requestAnimationFrameImpl: (callback) => frames.push(callback) },
  );
  assert.equal(scheduler.enqueue({ revision: 1 }), true);
  assert.equal(scheduler.enqueue({ revision: 2 }), true);
  assert.equal(scheduler.enqueue({ revision: 2 }), false);
  assert.equal(frames.length, 1);
  frames.shift()();
  assert.deepEqual(snapshots, [{ revision: 2 }]);
  assert.equal(scheduler.enqueue({ revision: 2 }), false);
  assert.equal(scheduler.enqueue({ revision: 3 }), true);
  frames.shift()();
  assert.deepEqual(snapshots, [{ revision: 2 }, { revision: 3 }]);
});
