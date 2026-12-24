# Working on Gná

Gná watches Gmail labels and tells Huginn about each newly labelled message once, without reading what the mail says. Read README.md for what it promises and does not do, then docs/subscriptions.md for how it decides what is new.

## What good work looks like here

An agent acts on every event, and nobody reads them first. A message reported twice makes it act twice, and a skipped message is never seen. When you touch detection, storage or delivery, work out what a crash, a restart or a repeated answer from Gmail leaves behind halfway through.

Nothing leaves Gná unless a person set a sink for exactly that identity and trigger. People watch Shadow mode to decide whether to trust it, so sending without a sink, or sending old Shadow events later, breaks what they were told.

People give Gná access to a mailbox because it asks for so little: the `gmail.metadata` scope, and of that only ids, labels, dates, the sender, the subject and the headers that mark automatic replies. Ask the person you work for before a change needs more.

One database holds several identities, so check every way your change could show one identity's accounts or events to another. Tokens are encrypted before they reach the database, and no command, log line or error message shows one.

Anyone who sends mail chooses its sender and subject. Keep both out of logs, prompts and error messages, and never use them to identify, deduplicate or authorize anything.

People run `status`, `health`, `subscription check` and `poll --once --dry-run` at any time because these move no cursor and send nothing. They learn that something stopped from `gna notices`, so a new way to fail needs a notice.

## How to know a change is right

- CI runs these, and all of them pass before a change is done: `test -z "$(gofmt -l cmd internal)"`, `go vet ./...`, `go test -race ./...`, `docker build -t gna:test .`.
- The database tests run on PostgreSQL only when `GNA_TEST_POSTGRES_URL` names a server. Set it for any change to a query or a migration.
- For a bug, first write a test that fails because of it. The table in docs/development.md says which test file covers which behavior. The tests use a fake Gmail and a fake Huginn, so trying a change never needs a real account.

## Writing the documentation

- When a user or operator would see a difference, update the page in docs/ in the same change. The table in README.md lists the pages by task.
- Describe only what works today. Say what Gná does not do and what it can miss as plainly as what it does, and do not document a guarantee that no test holds.
- README.md is for users and holds no design decisions. A reason goes in docs/ when users need it and in a code comment otherwise.
- Command output and error messages are documentation too, so they say what to do next.
