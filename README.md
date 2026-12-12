# Gná

Gná watches Gmail for changes and hands them to Huginn. It reads message
metadata with `gmail.metadata`, without reading message bodies. It does not
send mail, run agents or manage conversations.

Detection runs as plain code. Each tick reads Gmail history, filters changes by
label and compares them with the stored cursor. If the history cursor expires,
Gná resyncs the label.

Without a Huginn sink, Gná runs in Shadow mode: it records events and sends
nothing. With a sink, it delivers events to Huginn using an idempotency key.
SQLite or PostgreSQL stores cursors, reported items and events so a replay or
restart does not report old mail again.

Subscriptions are Markdown files in a local directory. Gná reloads them and
checks connector access regularly. A missing or malformed subscription is dropped.

## Setup

Gná is a single Go binary (`cmd/gna`). OAuth client secrets, connector tokens
and sink tokens are stored in the database, encrypted with AES-256-GCM. The
environment sets the database location, encryption key, subscription directory,
its identity and polling intervals.

| Variable | Default | Meaning |
| --- | --- | --- |
| `GNA_DATABASE_URL` | `/data/gna.db` | A SQLite path, or a `postgres://` URL |
| `GNA_SECRET_KEY` | required | 32 bytes in base64; make one with `gna key generate` and keep it in a secret |
| `GNA_SUBSCRIPTIONS_IDENTITY` | required for `serve` | Identity that owns this subscription directory; matches `^[a-z0-9][a-z0-9_-]{0,63}$` |
| `GNA_SUBSCRIPTIONS_DIR` | `/config/subscriptions` | One `*.md` file per subscription |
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
gna sink set huginn --url https://huginn.example  # asks for the trigger token; omit for Shadow mode
export GNA_SUBSCRIPTIONS_IDENTITY=personal
gna serve
```

`connector add` prints a Google consent address. The browser returns to a
loopback listener; when Gná runs in a pod, paste the address the browser ends
on instead. Gná keeps a grant only if it is for that very account and carries
exactly the requested scopes. A connector Google stops accepting is marked
revoked. Its subscriptions pause and keep their cursor, and they catch up after
`connector add` runs again.

Each connector belongs to one identity. Re-authorizing an account under another
identity fails. Subscriptions inherit their identity from the configured directory;
an `identity` frontmatter key is rejected. A subscription can only read a connector
owned by the same identity. A subscription that references a connector owned by
another identity pauses and records a notice. Events include the trusted identity
and account. Huginn receives the identity in `context.identity` and
`correlation.identity`, with the account in `context.account`.

A subscription is a Markdown note with frontmatter. `source` names what it
watches; each source declares its own filter key (Gmail's is `label`). Unknown
keys, an unknown source, a duplicate `id` within one identity or a missing file
drop the subscription at once and record a notice.

```markdown
---
id: billing
source: gmail
account: me@example.com
label: Label_123        # a Gmail label id; gmail.metadata cannot search with q
trigger: gmail-billing  # Huginn trigger name
enabled: true
---
Free text for people.
```

Run the tests with `go test ./...`. They use a fake Google server and a fake
Huginn; nothing calls Google or a real Huginn. Store and detection tests run on
SQLite, and on PostgreSQL too when `GNA_TEST_POSTGRES_URL` names a server.
