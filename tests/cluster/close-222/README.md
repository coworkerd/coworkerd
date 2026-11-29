# Hosted regression for #222

This handoff contains the test scripts and an inert workflow template. The product fixture under test is `7c1b4f8138672901ad33caa1bb2eeb525b176b9b`. The runner uses kernel `dfc32881542c25533a426a546dea1cbb98428704`, tree `fc8b876a26a8eaa1bcfe280a19ffd2941ded9d48`, from [build 46317157035 attempt 1](https://github.com/coworkerd/coworkerd/actions/runs/46317157035/attempts/1). It reuses x86-64 artifact `15333468900` and builds product daemons once for both kernels. The template configures only read access for the run token.

A repository maintainer with workflow write permission can use this recipe from a fresh product checkout.

```sh
git fetch origin codex/222-websocket-close-evidence codex/222-validation-handoff
git switch -c codex/222-hosted-targeted 7c1b4f8138672901ad33caa1bb2eeb525b176b9b
git restore --source origin/codex/222-validation-handoff -- \
  tests/cluster/close-222/source-proxy.cjs \
  tests/cluster/close-222/source-regression.mjs
git show origin/codex/222-validation-handoff:tests/cluster/close-222/hosted-targeted.yml.txt \
  > .github/workflows/close-222-targeted.yml
git add .github/workflows/close-222-targeted.yml tests/cluster/close-222
test "$(git write-tree)" = 2aefa511a8da8148a7e9e67b0fec3de95ac88063
git commit -m "Validate #222 delayed delivery and request drain"
git push origin HEAD:refs/heads/codex/222-hosted-targeted
```

The push triggers **WebSocket close and tenant delivery regression (#222)**. The job checks the stock/candidate 300 ms delay, the ordinary drain cutoff and active cancellation with an unresponsive POST, and the existing request abort, actor, and WebSocket scenarios. Check the job summary and the `close-222-targeted-1` artifact for the individual logs and cluster failure diagnostics. The targeted job is separate from the 256 first-attempt repeats planned after the final product pin.

— Team cow-b
