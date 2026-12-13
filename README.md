# Gná

Gná watches Gmail for changes and hands them to Huginn. It reads message
metadata with `gmail.metadata`, without reading message bodies. It does not
send mail, run agents or manage conversations.

Detection runs as plain code. Each tick reads Gmail history, filters changes by
label and compares them with the stored cursor. If the history cursor expires,
Gná resyncs the label.

Each identity and trigger pair has its own Huginn sink, or none. Without one,
that pair runs in Shadow mode: Gná records its events and sends nothing. With
one, Gná delivers them to Huginn using an idempotency key.
SQLite or PostgreSQL stores subscriptions, cursors, reported items and events so a
replay or restart does not report old mail again.

Subscriptions live in Gná's own database and are managed with `gna subscription`.
Gná reloads them and checks connector access regularly.

## Setup

Gná is a single Go binary (`cmd/gna`). OAuth client secrets, connector tokens
and sink tokens are stored in the database, encrypted with AES-256-GCM. The
environment sets the database location, encryption key and polling intervals.

| Variable | Default | Meaning |
| --- | --- | --- |
| `GNA_DATABASE_URL` | `/data/gna.db` | A SQLite path, or a `postgres://` URL |
| `GNA_SECRET_KEY` | required | 32 bytes in base64; make one with `gna key generate` and keep it in a secret |
| `GNA_POLL_INTERVAL` | `5m` | Catch-up poll per subscription |
| `GNA_RELOAD_INTERVAL` | `1m` | How often subscriptions and connectors are re-checked |

Each `gna` command that opens the database first brings its schema up to date.
Upgrades only go forward, so back up the database before deploying a new
version. A `gna` older than the database's schema refuses to start.

Set up once, then add one connector per account:

```sh
gna key generate                              # store the output as GNA_SECRET_KEY
gna google client set --id CLIENT_ID          # asks for the client secret
gna connector add google --identity personal --account me@example.com --scope gmail.metadata
gna connector list
gna connector verify                          # refreshes each token, checks account and scopes
gna gmail labels --account me@example.com    # label ids to use with --label
gna subscription add --identity personal --slug billing --account me@example.com \
  --label Label_123 --trigger gmail-billing   # a Gmail label id; gmail.metadata cannot search with q
gna sink set huginn --identity personal --trigger gmail-billing \
  --url https://huginn.example                # asks for the trigger token; omit for Shadow mode
gna serve
```

`connector add` prints a Google consent address. After consent the browser
returns to a loopback listener. When Gná runs elsewhere, such as in a pod or
over SSH, there are two ways to finish:

- Paste. Run it with a terminal (`kubectl exec -it POD -- /gna connector add …`).
  The browser's last page will not load. Copy the whole address from its
  address bar and paste it into the terminal. Only the query part is needed.
- Forward the port. Choose a fixed port with `--listen 127.0.0.1:8085`, then
  forward it with `kubectl port-forward POD 8085:8085` or
  `ssh -L 8085:127.0.0.1:8085 HOST`. The browser then reaches Gná directly.

A listener on `0.0.0.0` still sends Google a `127.0.0.1` redirect, because
Google accepts only loopback redirects for this kind of client. Gná keeps a
grant only if it is for that very account and carries
exactly the requested scopes. A connector Google stops accepting is marked
revoked. Its subscriptions pause and keep their cursor, and they catch up after
`connector add` runs again.

Each connector belongs to one identity. Re-authorizing an account under another
identity fails. A subscription can only read a connector owned by its own
identity: the database refuses anything else with a composite foreign key. Events
include the identity and account. Huginn receives the identity in
`context.identity` and `correlation.identity`, with the account in
`context.account`. `connector remove` deletes a connector nothing refers to;
otherwise it erases the token and keeps the row, and its subscriptions pause.

### Sinks

A sink serves exactly one identity and one trigger, with its own token. A
subscription whose pair has no sink stays in Shadow mode, even if other pairs
have one. An event that is still pending goes to the sink of the trigger it was
recorded under, so changing a subscription's trigger does not reroute it.

```sh
gna sink list                                  # never shows tokens
gna sink remove huginn --identity personal --trigger gmail-billing
```

### Subscriptions

A subscription is named `IDENTITY:SLUG`. `--source` names what it watches (only
`gmail` for now); each source has its own filter flag, Gmail's is `--label`.

```sh
gna subscription list [--identity personal] [--all]
gna subscription update personal:billing --label Label_456 --if-version 1
gna subscription disable personal:billing      # stops it and clears its cursor
gna subscription enable personal:billing       # takes a fresh baseline
gna subscription archive personal:billing      # final; keeps its events, frees the slug
```

Before `serve`, or after a change, check what it would do:

```sh
gna subscription check       # each active subscription: ok with its sink or Shadow mode, or why it would pause
gna poll --once --dry-run    # reads each one once and lists the events a tick would record
```

Neither moves a cursor, records an event or calls a sink. A subscription without
a cursor reports the position `serve` would take as its baseline.

To watch Shadow mode, read what `serve` recorded. These commands only read:

```sh
gna status                                     # cursors, event counts per status, sinks, connectors
gna events --identity personal --status shadow --limit 20
gna notices --limit 20                         # paused subscriptions, expired cursors, revoked connectors
```

Every change bumps the subscription's `version`. With `--if-version`, a change
fails if someone else changed the subscription first. Changing the label,
account or source spec starts a fresh baseline on the next tick. An active
subscription that cannot run (no active connector, a missing scope) pauses with
one notice and keeps its cursor, so it catches up once the problem is fixed.

The schema follows one design in both databases (`internal/store/migrations`):
singular table names, an `id` identity key, business keys as named unique
constraints, `timestamptz` and `jsonb` columns (text with checks in SQLite), and a
CHECK on every status column.

### MCP for agents

`gna mcp` serves the same subscription management to agents over MCP (streamable
HTTP at `/mcp`, a probe at `/healthz`). It is meant to sit behind Huginn's scoped
MCP proxy:

| Tool | Does |
| --- | --- |
| `list_sources` | kinds Gná can watch and what their filter means |
| `list_connectors` | the identity's accounts, without tokens |
| `discover_source` | an account's filter values, e.g. Gmail label ids |
| `list_subscriptions`, `get_subscription` | read subscriptions and their `version` |
| `create_subscription` | add one, marked `managed_by: mcp` |
| `update_subscription`, `set_subscription_status` | change one; needs the `version` read |
| `list_events`, `list_notices` | what the identity's subscriptions recorded |

Every tool takes an `identity` and sees only that identity's rows. Huginn binds it
to the caller's `identity_binding` row for service `gna`, key `identity`, so the
agent never chooses it, and a caller without a binding gets no Gná tools. Gná also
checks the identity against the caller's bearer token. `GNA_MCP_TOKENS_FILE`
grants each token its identities, or `*` for all. There is no unauthenticated mode.

```json
{"tokens": [{"token": "at least 32 random characters", "identities": ["*"]}]}
```

```yaml
# huginn.yaml
mcp:
  gna:
    transport: http
    url: http://gna-mcp.default.svc.cluster.local:8080/mcp
    auth:
      value_from:
        env: GNA_MCP_TOKEN
presets:
  assistant:
    mcp:
    - server: gna
      allow: [list_subscriptions, create_subscription]  # and the other tools
      bind:
        identity: binding.gna.identity
```

`GNA_MCP_LISTEN` sets the address (default `:8080`).

Run the tests with `go test ./...`. They use a fake Google server and a fake
Huginn; nothing calls Google or a real Huginn. Store and detection tests run on
SQLite, and on PostgreSQL too when `GNA_TEST_POSTGRES_URL` names a server.
