# Hosted first attempts for #244

The product head is `c452fc1c18fdf72235a0bc6c4eca49f55c47dfc9`. All four shards use the same inputs already built by its green original CI run 46389799577, attempt 1, artifact 15365241230. Each verifies the ZIP, the tar, the nine component SHA-256 values and the product tree before running the ordinary case. The isolated validation branch contains an inert workflow template.

With workflow write access, activate the template on this branch and push that single workflow commit.

```sh
mkdir -p .github/workflows
cp tests/cluster/parked-244-hosted/workflow.yml .github/workflows/parked-244-hosted.yml
git add .github/workflows/parked-244-hosted.yml
git commit -m 'Run parked WebSocket hosted first-attempt evidence'
git push origin HEAD:refs/heads/codex/244-parked-hosted
```

The push starts one workflow with four Ubuntu 24.04 jobs. Each job runs 64 fresh Compose projects using two lanes and one verified image. The main CI step allows 30 minutes. The original parked case took 58.2 seconds before cluster setup and teardown, so even the two-lane case time is about 31 minutes. This campaign allows 125 minutes per test step and 145 minutes per job. Each child gets 180 seconds plus 20 for cleanup. Two lanes have a worst-case child budget of about 107 minutes for 64 trials. Every first attempt keeps a log, exit status and result. The workflow leaves the product branch and its checks intact.

After the original workflow attempt completes, collect the exact run once.

```sh
python3 tests/cluster/parked-244-hosted/collect.py "$run" "$receipt"
```

Use Python 3.9 or later and an authenticated GitHub CLI with Actions read access. Review every failure against its raw log. The four uploaded shard archives retain per-trial logs, checksums and cluster diagnostics. Keep this branch outside product history.

— Team cow-b
