# Gná

Gná watches external systems for changes and hands them to Huginn. Later it
will also carry out the external actions (effects) that Huginn's agents decide
on, because it is the only place that holds write credentials.

- Detection is plain code, so watching costs no model tokens. Each tick re-reads the source
  and compares it with the last version it processed (level-triggered). A push
  notification only means "look now".
- Huginn owns identity, conversations, tasks and approvals. Gná never runs an
  agent and never touches a conversation.

## M0 scope

- One Gmail account, metadata only (`gmail.metadata`), Shadow mode: Gná records
  what it would report and sends nothing unless the Huginn sink is turned on.
- Detection uses Gmail `users.history.list` with `historyId` as the version,
  filtered by label, and resyncs when the cursor expires.
- Subscriptions come from a swappable source (a local directory or Muninn
  notes with frontmatter). A malformed or missing subscription is dropped.
- State lives in SQLite, so a replay or restart does not report old mail again.

Not in M0: sending mail or any other effect, multiple accounts, MCP, plugin
isolation, Notion projection.
