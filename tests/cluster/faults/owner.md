# Recovering two tenants after a lost storage reply

Follow the [cluster setup](../README.md#requirements-and-commands) through
the daemon build. Run the following from the repository root.

```sh
node --test tests/cluster/faults/owner-history.test.mjs
node tests/cluster/run.mjs "$kernel" owner-boundaries
```

Both tenants use the same Worker, class, binding, object name and request
numbers. They write distinct values in interleaved requests. The test
resolves both namespaces independently and compares each routed reply with
the object ID and confirmed rows for that tenant.

After process rotation the witness tenant reopens and drains first. The
relay lets storage accept the other tenant's conditional small-log create
and holds the 200 response. The [shared barriers](README.md) kill the node
at that point. The case lists each tenant's database independently, replays
the selected LTX, checks the page checksums and opens the result in SQLite.

The restarted node must read back all four confirmed values. Retrying a
write to one tenant must preserve both histories, including the other
tenant's pages. The checks of partner votes and deletion order in the unit
tests use model events. The cluster case observes only client and storage
traffic outside the node.
