# Published final pin

Product PR303 commit `49ac06918bc7019c562709927c9494dfe150d56b` atomically adds this [pin](pin.json) to the dependent node/protocol changes. [Archive build 47065558129](https://github.com/coworkerd/coworkerd/actions/runs/47065558129) and both architecture jobs passed; [release](https://github.com/coworkerd/coworkerd/releases/tag/kernel-9f375320addb-run-47065558129-1) is published, not a draft.

Both release archives were downloaded and installed through the repository fetcher using `--local-dir` and their architecture. It verified the compressed archive digest, build record, all installed file digests, ELF architecture and generated allowlist association. The copied build records identify product `77f0887a3acb7d1f6ee50c2ce29d3374fa00af6b`, kernel `9f375320addb8a8986d11d97540d25da45d726d7`, workflow `855995f5be5b8771edb938d1ffb7ab23c9b7fc8b`, run47065558129 attempt1. The default-branch history check returned the recorded tree. The ARM64 production binary digests equal those of the full local gate; the new kernel commit changes only the lookup-credit test wait.

Reproduce from product49ac069: `python3 scripts/fetch-kernel.py --arch linux-arm64 --json` and the corresponding `linux-x86_64` command. Verify the commit history with `kernel_artifacts.fork_default_tree()` and compare its tree with the pin. `SHA256SUMS` and the two exact kernel records here permit independent comparisons with downloaded archives. The base releaseTag inside kernel.json omits the run suffix by repository convention; the published pin names the run-specific release.

Hosted product checks on the new pin are still pending. The earlier failed archive and old-pin product checks remain failures; this record does not replace the final hosted merge gate.
