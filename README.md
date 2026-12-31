# Gná

Gná watches Gmail labels and reports each newly labelled message once. It is
for people who run [Huginn](https://github.com/progamesigner/huginn), a
self-hosted agent harness, and want an agent to hear about new mail without
giving any program access to the body of the mail. Gná asks Google only for the
`gmail.metadata` scope. It reads message ids, thread ids, labels and dates,
and of a newly labelled message also the sender, the subject and the headers
that mark automatic replies.

Until you tell it where to send events, Gná runs in Shadow mode: it records
what it would report in its own database and sends nothing.

What it does not do:

- By default it polls every five minutes. Optional Gmail Pub/Sub pull hints wake
  it sooner, while periodic polling stays on as a fallback.
- An event carries the thread id, the message ids, and the sender, subject and
  date of one message. It has no body and no attachments. Whatever receives
  the event has to look those up itself.
- It reports mail that arrives under a label or is given the label later. It
  does not report removed labels, deleted mail or read state.
- Gmail is the only source and Huginn the only destination.
- It does not send mail or run agents.

## Get started

You need a checkout of this repository, for the migrations that create the
tables, and Go 1.27.5 or newer. Run `go build -o gna ./cmd/gna` and put `gna`
on your PATH. You can also download the binary for your platform from
[GitHub Releases](https://github.com/progamesigner/gna/releases); check out
the same version. The [container image](docs/deployment.md#container-image)
includes the migrations and needs no checkout.

### Try it without an account

In the checkout, start a temporary PostgreSQL 18 server with Docker in a POSIX
shell. This example uses port 55432 on the loopback interface and a test password.
You can try Gná without connecting to Google or Huginn.

```sh
docker run --rm -d --name gna-demo -p 127.0.0.1:55432:5432 \
  -e POSTGRES_DB=gna -e POSTGRES_PASSWORD=test postgres:18
until docker exec gna-demo pg_isready -h 127.0.0.1 -U postgres -d gna; do sleep 1; done
export GNA_DATABASE_URL='postgres://postgres:test@127.0.0.1:55432/gna?sslmode=disable'
export GNA_SECRET_KEY="$(gna key generate)"
cp gna.example.yaml gna.yaml
DATABASE_URL="$GNA_DATABASE_URL" go tool dbmate --migrations-dir migrations --no-dump-schema --migration-lock migrate
gna status
```

`gna` reads `gna.yaml` in the working directory, which takes the address and
the key from those two variables. You should see:

```
Subscriptions:
SUBSCRIPTION  STATUS  CONNECTOR  SPEC  POSITION  SYNCED  SHADOW  PENDING  DELIVERED  FAILED

Sinks:
No sinks: every trigger is in Shadow mode.

Connectors: 0 active, 0 revoked, 0 removed (gna connector list)

Watches:
No Gmail watches (polling-only mode).
```

Stop the demo with `docker stop gna-demo`. This deletes the demo database.

### Watch a label

For real use, point `GNA_DATABASE_URL` at a persistent PostgreSQL database,
run the `dbmate` command above for it and keep `GNA_SECRET_KEY` somewhere safe. The key encrypts the tokens in the database.
If you lose it, Gná cannot read them and you have to authorize every account
again.

You need a Google Cloud project with the Gmail API enabled and an OAuth client
of the type "Desktop app". [Google accounts](docs/connectors.md) says what to
set up and what Gná checks.

An identity is a name you choose for whoever owns an account, such as
`personal`. A trigger is the name of the Huginn trigger that events are meant
for. Gná records it even in Shadow mode.

```sh
gna google client set --id CLIENT_ID          # asks for the client secret
gna connector add google --identity personal --account me@example.com
gna gmail labels --account me@example.com     # label ids to use with --label
gna subscription add --identity personal --slug billing --account me@example.com \
  --label Label_123 --trigger gmail-billing
gna subscription check
gna serve
```

`connector add` prints an address to open in a browser. After you consent, it
prints `Connected google:me@example.com`. `subscription check` should print
`ok` for `personal:billing`, with `shadow` in its detail. `serve` logs
`gna started` and keeps running.

The first poll only notes where the mailbox is now, so mail that already has
the label is not reported. Give the label to a new message and wait up to five
minutes. Then, in another terminal with the same directory and variables:

```sh
gna events --status shadow
```

You should see one row with the thread id under `OBJECT` and the message id
under `ITEMS`.

### Send events to Huginn

```sh
gna sink set huginn --identity personal --trigger gmail-billing \
  --url https://huginn.example                # asks for the trigger token
```

From the next poll on, new events for that identity and trigger go to Huginn.
Events already recorded in Shadow mode are not sent.
[Sending events to Huginn](docs/huginn.md) shows the request Huginn receives
and how Gná retries.

## Everyday use

```sh
gna status                   # cursors, event counts per status, sinks, connectors
gna events --limit 20        # the newest events, with delivery attempts and errors
gna notices                  # polling, connector, watch, push and delivery alerts
gna health                   # how much of the last 7 days was polled, and every gap
gna subscription check       # what serve would run, and where each event would go
gna poll --once --dry-run    # reads Gmail once and lists what a poll would record
gna connector verify         # refreshes each token and checks its account and scopes
```

The first five only read the database. None of the seven moves a cursor, records
an event or calls Huginn. `gna help` lists every command.

You can run these while `serve` is running. It picks up changed subscriptions
and connectors within a minute and needs no restart.

## Documentation

| I want to… | Start here |
|---|---|
| Authorize a Google account, from this machine or a remote one, and verify or remove it | [Google accounts](docs/connectors.md) |
| Watch a label, change or stop a subscription, and know what is reported and what is missed | [Subscriptions and detection](docs/subscriptions.md) |
| Find out when polling worked over a period, and when it did not and why | [Sync health](docs/health.md) |
| Send events to Huginn, see the request it receives, or go back to Shadow mode | [Sending events to Huginn](docs/huginn.md) |
| Change the settings, configure PostgreSQL, run the container and upgrade | [Deployment](docs/deployment.md) |
| Change the code, run the checks or cut a release | [Development](docs/development.md) |
| Change the code with a coding agent | [AGENTS.md](AGENTS.md) |

## License

The source code and documentation for Gná are licensed under the [Apache License 2.0](LICENSE). Third-party licenses are included in `/licenses` in container images and in the separate release license archive.

Copyright (c) 2026 Yang Sheng Han
