# Unreleased operator notes

## Control-plane address registrations through the object store

`coworkerd-apiserver` now registers its own addresses in the object store (`members/control-plane-<id>`, renewed every 10 s and removed on clean shutdown), and nodes read those registrations with their existing `members/` listing before opening tenant ingress. `POST /__coworkerd/control-plane` and the in-memory address announcements on the peer listener are removed; `egress.clusterAddresses` keeps its meaning.

**Upgrade order:** upgrade the control planes before the nodes. Upgraded control planes write their registrations to the object store (which older nodes ignore) and stop sending `POST /__coworkerd/control-plane`; older nodes keep previously announced addresses for up to 10 minutes, and each upgraded node reads the store registrations immediately on startup. For rollouts taking longer than 10 minutes, list the control planes in `egress.clusterAddresses` until every node is upgraded. No object storage identity or policy changes are needed: nodes already hold `Read` and `List` on `members/*`.
