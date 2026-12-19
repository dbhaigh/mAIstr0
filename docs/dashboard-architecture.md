# Dashboard architecture

The dashboard uses TypeScript, JavaScript, HTML and CSS. Under `web/src/`,
`app.ts` coordinates the views and `shared/types.ts` defines their data and
action contracts. Other modules include:

- Interactive Orchestrator: `views/orchestrator-chat.js`,
  `views/orchestrator-controls.js`, and `views/orchestrator-sessions.js`.
- Cluster & Workload: `views/cluster.js`, `views/cluster-setup.js`,
  `views/nodes.js`, `views/routing.js`, and the node/task components.
- Memory & Learning: `views/memory.js`.
- Pairing flows: `components/pairing-dialog.js`; shared view-model functions
  project PIN display state without changing the pairing API.

Source modules use explicit ES-module imports and exports. Node tests import
shared helpers directly and exercise rendering with a simulated DOM.
`entry.js` lists the app modules; `scripts/build.mjs` uses esbuild with
`bundle: true` and `format: "iife"` to produce one classic browser script. The
browser does not fetch modules, and application functions are not attached to
`window`.

The Go binary embeds `web/static/` through `web/embed.go`. That directory
contains the page, hashed JS/CSS, and Brotli representations; it does not
duplicate stable aliases or gzip files. The handler resolves `/app.js` and
`/style.css` to the hashes referenced by the page, and generates/caches gzip
representations at runtime. Generated files remain committed because ordinary
Go builds need them; CI rebuilds and checks for drift.

Snapshot events retain their data-only SSE framing. Heartbeats are separate
named events.
The hub coalesces build requests and suppresses byte-identical frames. The
client tracks section signatures to avoid redundant DOM updates. Current
measurements and a future, versioned delta-event proposal are in
[dashboard-events.md](./dashboard-events.md).

The task list reconciles pages and live updates by task ID. It compares
sequence numbers from the same origin before falling back to timestamps.
The live window is bounded separately from rows fetched by cursor. Each new
search invalidates earlier requests. Memory refreshes share a generation,
but each section renders and retries independently.

See the [frontend guide](../web/README.md) for type-checking, bundle
regeneration, the snapshot test harness and the Go embed checks.
