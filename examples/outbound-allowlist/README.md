# Outbound policy

This policy allows exact HTTP origins from its administrator-supplied `ALLOWED_ORIGINS`
parameter. Other destinations receive an ordinary HTTP 403 without a network request.
An invalid parameter receives HTTP 500. An empty list denies everything.

With the administrator credential configured as in the installation guide, run from this directory:

```sh
cowctl tenant create platform
cowctl init --tenant platform
cowctl deploy
cowctl tenant update customer --outbound-worker platform/outbound-allowlist --outbound-params-file params.json
cowctl tenant get customer
```

The customer tenant must already exist. Edit `params.json` to name the origins the customer
needs, including the scheme and any non-default port, without a trailing slash. Updating
parameters replaces the whole attachment, so repeat `--outbound-worker` with the update.
The file becomes per-call `env.ALLOWED_ORIGINS`; it is not a global environment change.
The runtime also supplies trusted `env.COWORKERD_OUTBOUND_SOURCE` metadata. Parameters must
not use that reserved name or collide with the policy Worker's bindings or secrets.

The node's direct defaults still apply to the policy's own network request. With `defaultPolicy: public`, public HTTP(S)
on the configured public ports needs no private grant. To reach an approved internal service,
the administrator grants the **policy tenant** private access:

```sh
cowctl tenant update platform --private-network
```

Grant this only to a policy tenant whose Workers the administrator controls. The grant also
allows public destinations on other ports and overrides the direct `defaultPolicy` restriction;
it never opens loopback, link-local, metadata, reserved or cluster addresses. An origin allowlist
in JavaScript is not DNS-pinned IP filtering: with a private grant, an allowed hostname may resolve
to a private address. Keep the node's cluster-address coverage current and use a network boundary
when the policy requires narrower address guarantees.

The policy forwards with `redirect: 'manual'`. The customer's redirect-following fetch sends each
next hop through the policy again. Responses and streaming bodies are returned unchanged.
Secrets, if a policy needs them, belong to the platform Worker's deployment and are set with
`cowctl secret put`; do not put credentials in the origin list.

Clearing an attachment restores direct node policy; it does not disable the customer's network:

```sh
cowctl tenant update customer --no-outbound
```

Missing or unavailable attached Workers fail closed. See the installation guide's outbound
migration section before upgrading a fleet with old node lists or old control-plane writers.
