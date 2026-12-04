# Same-pair scheduler overlap diagnostic

Separate c32 diagnostic, not rate evidence. Both raw scheduler/syscall recordings have zero lost or duplicate records and zero scheduler discontinuities. Node and the busiest copy are selected from the same measured workload identity and host namespace mapping. On-CPU interval intersections cover the complete monotonic measurement window. Observer CPUs are 6–9; measured processes use CPUs 0–5. Recordings are written to VM tmpfs and exported after normal recorder exit.

Node + busiest-copy overlap is 3.382% of the baseline window and 40.257% of the candidate window. Node on-CPU is 56.272%→94.913%; the busiest copy is 46.422%→42.869%. This is the busiest copy, not the sum of all copy threads. These observations support greater concurrent progress but are not a complete causal decomposition. Calls per activation, replies per write and second-copy timing remain pending. No process-memory capture was used.
