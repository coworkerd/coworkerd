# Upload without cowctl

`upload.py` uses Python 3's standard library to package one self-contained ES module,
upload it, and activate it. It needs no npm packages, Wrangler, cowctl or external tar
program. The tenant must exist, its credential must be in `COWCTL_TOKEN`, and the
control plane must allow path routing. It creates the route `/<tenant>/<worker>`.

From the repository root, with a credential already loaded into the environment:

```sh
python3 examples/upload-archive/upload.py examples/upload-archive/hello.js \
  --url http://127.0.0.1:8940 --tenant example --worker hello --version v1
```

The script prints the upload response. Nodes follow the new revision within their
poll interval; after convergence, call the ingress (not the control plane):

```sh
curl http://127.0.0.1:8930/example/hello
```

Use a new version for changed code. After a lost response or an uncertain deployment
outcome, retry the same command with the same file and options. The script sends one
request and follows no redirects; it does not retry a write automatically or wait
for nodes to converge. It supports a single ES module without imports of other
local files, bindings or static assets. The [archive format](../../docs/control-plane-api.md#61-upload-archive)
describes those fields for a fuller uploader.
