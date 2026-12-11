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

## Control-plane address registrations through the object store

`coworkerd-apiserver` now registers its own addresses in the object store (`members/control-plane-<id>`, renewed every 10 s and removed on clean shutdown), and nodes read those registrations with their existing `members/` listing before opening tenant ingress. `POST /__coworkerd/control-plane` and the in-memory address announcements on the peer listener are removed; `egress.clusterAddresses` keeps its meaning.

**Upgrade order:** upgrade the control planes before the nodes. Upgraded control planes write their registrations to the object store (which older nodes ignore) and stop sending `POST /__coworkerd/control-plane`; older nodes keep previously announced addresses for up to 10 minutes, and each upgraded node reads the store registrations immediately on startup. For rollouts taking longer than 10 minutes, list the control planes in `egress.clusterAddresses` until every node is upgraded. No object storage identity or policy changes are needed: nodes already hold `Read` and `List` on `members/*`.
