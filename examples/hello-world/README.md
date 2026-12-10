# hello-world

The Worker of the quickstart ([online guide](https://github.com/coworkerd/coworkerd/blob/main/docs/guide/quickstart.md); `docs/quickstart.md` in the release package): plain JavaScript,
no dependencies, no build step.

| Request | Answer |
| --- | --- |
| `GET /<tenant>/hello-world` | `Hello from Coworkerd!`, with a line from `console.log` (visible in `cowctl logs`) |
| `GET /<tenant>/hello-world/secret` | Whether the secret `API_KEY` exists and how many characters it has (the value is never echoed) |

With a tenant and its credential as the quickstart's section 2 makes them (the tenant `acme`, its credential in `~/.cowctl/token`):

```bash
cowctl init --tenant acme
cowctl deploy
curl http://127.0.0.1:18080/acme/hello-world
cowctl logs
printf 'my-first-secret' | cowctl secret put API_KEY
cowctl deploy --secret API_KEY
curl http://127.0.0.1:18080/acme/hello-world/secret
```

`cowctl init` writes `cowctl.json` with the tenant, control plane, ingress and credential file; the Worker name comes from `wrangler.jsonc`. `cowctl deploy` builds, uploads a new version, trial-loads it, switches to it and waits for the nodes; the route is `*/acme/hello-world`. The final request returns `API_KEY has 15 characters`.

This directory is also an ordinary wrangler project (`wrangler.jsonc`), which `cowctl deploy` builds with wrangler.
