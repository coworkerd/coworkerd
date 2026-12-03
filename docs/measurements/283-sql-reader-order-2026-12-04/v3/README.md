# SQL occupancy and buffered input

The v3 diagnostic repeats the unchanged candidate SQL case once, with source-contained logging of SQL ExecutionScope begin/end and raw read completion feeding BufferedMessageStream. It fails at the queued HTTP read after interrupted writes (503 RESULT_UNCERTAIN instead of 200). This is an instrumented order reading, not performance data. source-diff.patch is against a230c7217; the product source/binary are the same as v2. The production branch remains unchanged.

For each of four sessions, raw reads have continuous byte offsets. The pinned Cap’n Proto decoder consumes all frames; the analyzer requires identical frame/envelope/consumed-message counts and checks Call/Finish question IDs. Raw delivery means bytes have reached the library buffer, not the time they reached the OS socket. Decoded frames retain request identity where present. No missing-prefix reconstruction is used.

Two long holds:

| Session | Hold ms | Same-thread synchronous SQL scope overlap ms | Before hold, already in message buffer | Subsequent Call |
|---|---:|---:|---|---|
| 3 | 29998.668180 | 29998.190887 | Release, 0.121 ms before hold | Delivered after hold; see decoded envelopes |
| 1 | 29995.404847 | 29994.250931 | Release and Finish, 0.183 ms before hold | Invocation34, delivered 29995.448 ms after hold began |

The SQL scopes are synchronous sqlite wrapper execution, paired on the same thread identifier as the boundary. They cover virtually the entire holds. Therefore the evidence does **not** establish 30 seconds of extra reader waiting while the loop was free. It establishes a change of ordering before synchronous execution, including already-buffered control messages. Not all Release/Finish/Call messages previously mentioned were already buffered: the data distinguishes each one.

Separately, the baseline with only `delay(1000)` inserted after writers are running/prepared and before queued reads passed all unchanged assertions. The patch and full output are included. A single pass does not rule out a timing issue; it does not justify declaring a reproduced independent baseline SQL defect.

Reproduction: use rpc-stream-summary.c++ with the pinned Cap’n Proto dependency to decode session-N.bin to session-N-envelopes.jsonl; then run `python3 analyze-buffered-sql.py . child.log`. Predecoded envelopes and byte read records are included. No change to the hold rule has been made. Gain decomposition (calls per activation, replies per write, CPU overlap and second-copy start) remains pending.
