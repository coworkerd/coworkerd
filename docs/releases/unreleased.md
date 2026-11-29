# Unreleased operator notes

## Durable Object admission and descriptor limits

After a Durable Object fetch reply is fully relayed, the node can reuse its admission credit
while the transport is closing. Each durable process reserves four descriptors per extra raw
call. The reserve is one sixteenth of its configured logical limit, rounded down to between
one and 32 calls. The default 512 logical calls now allow up to 544 raw calls and require
128 more descriptors per durable process.

The reservation counts against the node's inherited hard `RLIMIT_NOFILE`. On a tight host it
can lower automatically sized ordinary call or ingress WebSocket capacity. The node refuses
startup if the hard limit does not admit the process plan and one ingress WebSocket.
[Waiting-call capacity](../guide/install.md#waiting-call-capacity)
