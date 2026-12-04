# Concurrent sweep cost comparison

Same product1e4192 binaries, original119a runtime versus564dbf997, Linux ARM64 six CPUs, free copy growth. Every window requires full status/body/routing/accounting guards; failed windows are excluded.

Ordinary64B calls at c32, six alternating windows per side: all12 valid. Baseline rates5986.59,6578.61,6797.30,6650.34,6447.20,6760.99; candidate6389.97,6934.63,6794.07,6665.98,6854.29,6740.29. Aggregate6536.83→6729.89 rps (+2.95%); pooledp99 11.67→12.86ms (+10.15%). The earlier5.5% throughput loss is not reproduced in this sample; this is not a proof that all regressions are excluded or an isolated sweep-flag attribution.

Original4MiB allocating stream ABBA: three baseline windows invalid, one baseline c32 valid327.43rps. All four candidate windows valid: c8 292.57/294.80; c32 316.76/318.20. No stable stream baseline cost inference is made from the failed windows.

Exact hashes, scripts, raw window records and summaries are attached compressed. Local paths use placeholders. Full product gates, x86 validation and final independent reading remain pending.
