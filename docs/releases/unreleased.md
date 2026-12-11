# Unreleased operator notes

Tenant outbound Workers replace the node's `egress.tenants` lists. Administrators attach a Worker and
parameters through the tenant API or `cowctl tenant update --outbound-worker`; global `fetch()` from
ordinary Workers and Durable Objects runs through that policy. The policy's private-network permission
belongs to its own tenant; customer concurrency, request-start and byte accounting remain with the customer.

This is a breaking configuration transition: any `egress.tenants` key, even empty or null, stops startup
with a migration message. The old allow/deny/internal lists and per-tenant rate overrides are removed.
Node defaults, unconditional destination refusals, DNS-pinned address checks and per-tenant usage counters
remain. Upgrade all control-plane writers before using the new fields, and do not serve a mixed old/new
node fleet with attachments. Direct upgrades require a maintenance window. The
[installation guide](../guide/install.md#11-egress-tenant-code-reaching-the-network) and
[outbound policy example](../../examples/outbound-allowlist/README.md) describe setup and rollback.

## Control-plane addresses and node state summaries through the object store

- **Control-plane address registrations:** `coworkerd-apiserver` registers its own addresses in the object store (`members/control-plane-<id>`, renewed every 10 s and removed on clean shutdown), and nodes read those registrations with their existing `members/` listing before opening tenant ingress. `POST /__coworkerd/control-plane` and the in-memory address announcements on the peer listener are removed; `egress.clusterAddresses` keeps its meaning.
- **Node state summaries:** Each node writes a bounded state summary (`members/<nodeId>/<epoch>.summary`, no per-tenant data) beside its heartbeat on change (applied tenant index revision, drain state, deployment counts, or process set/state) and refreshes it every 30 s for moving numbers such as `residentBytes`. `GET /v1/status`, `GET /v1/nodes`, and `GET /v1/nodes/{node}` now answer solely from the object store's `members/` listing and ETag-cached `.summary` and `.suspects` objects instead of calling `GET /__coworkerd/state` on every node (`GET /__coworkerd/state` remains on nodes for direct inspection). Each node entry now includes `summaryAgeMs`, and in `/v1/nodes` the per-tenant `usage` and `tenants` fields remain present as `null` (use `/v1/usage` for hourly usage). During a store outage, `reachable` remains `true` while the heartbeat age stays within `membership.ttlSeconds + membership.livenessGraceMs` and transitions to `false` once past that limit (with `problem` naming since when the store could not be read), while keeping the last known fields and advancing `summaryAgeMs` in the response and in `cowctl status` / `cowctl node list`.

**Upgrade order:** upgrade the control planes before the nodes. That order works for both changes:

1. Upgraded control planes write `members/control-plane-<id>` (which older nodes ignore) and stop sending `POST /__coworkerd/control-plane`; older nodes keep previously announced addresses for up to 10 minutes, and each upgraded node reads the store registrations immediately on startup. For rollouts taking longer than 10 minutes, list the control planes in `egress.clusterAddresses` until every node is upgraded.
2. While nodes are still on the older release (before they write `members/<nodeId>/<epoch>.summary`), the effect is display-only: upgraded control planes report those members as `reachable: false` with `summaryAgeMs: null` and a `problem` naming the missing summary, and `cowctl deploy` names them as not confirmed after its usual 15 s wait while the deployment still completes and applies on the nodes normally. Once each node is upgraded, it writes its summary on startup and appears `reachable: true`.

No object storage identity or policy changes are needed: nodes already hold `Read` and `List` on `members/*` and `Write` on `members/<nodeId>/*`.
