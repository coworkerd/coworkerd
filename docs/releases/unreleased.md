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
