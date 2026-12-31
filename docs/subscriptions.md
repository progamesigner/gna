# Subscriptions and detection

A subscription tells Gná to watch one Gmail label of one account. It belongs
to an identity and is named `IDENTITY:SLUG`, for example `personal:billing`.
It also names a trigger, which decides where its events go. Subscriptions live
in Gná's database.

## Add a subscription

Gmail labels are watched by id. List the ids of an account that already has a
[connector](connectors.md):

```sh
gna gmail labels --account me@example.com
```

Then add the subscription:

```sh
gna subscription add --identity personal --slug billing --account me@example.com \
  --label Label_123 --trigger gmail-billing
```

| Flag | Meaning |
|---|---|
| `--identity` | The owner. It must own the account's connector |
| `--slug` | The name within the identity |
| `--account` | The Google account to read |
| `--label` | The Gmail label id. The `gmail.metadata` scope cannot search with a query, so a label is the only filter |
| `--trigger` | The Huginn trigger the events are for |
| `--disabled` | Store it without running it |
| `--source` | What to watch. `gmail` is the default and the only value |

Identities, slugs and triggers use lowercase letters, digits, `_` and `-`,
start with a letter or digit, and are at most 64 characters long. Gná does not
check that the label exists.

`serve` reads the subscriptions again every `reload_interval`, one minute
by default, so it needs no restart after any command on this page.

## What is reported

The first poll of a subscription is its baseline. Gná stores the mailbox's
current history position as the subscription's cursor and reports nothing.
Mail that already has the label is not reported. The one exception is a
[resync](#when-gmail-no-longer-has-the-history): it can report mail that is up
to `resync_skew` older than the last successful poll, even from before the
baseline.

After that, each poll asks Gmail what changed since the cursor and keeps two
kinds of change: a message added with the label, and the label added to an
existing message.

- Each message is reported once per subscription, even if the label is removed
  and added again.
- New messages of one thread found in the same poll become one event. A later
  reply becomes a new event for the same thread that lists only the new
  message.
- An event holds the thread id, the message ids, the account, the trigger, the
  history position and the [details of one message](#sender-subject-and-automatic-replies).
  It holds no body.
- Gná stores the events and the new cursor in one database transaction, so a
  restart or a repeated answer from Gmail does not report a message twice.

What is not reported: a label being removed, mail being deleted or read, and
mail that got the label while the subscription was disabled.

Gná polls each subscription every `poll_interval`, five minutes by
default. When you configure [Gmail Pub/Sub](#push-notifications-gmail-watch-and-pubsub),
push notifications wake the account's subscriptions sooner and periodic polling
stays on as a fallback.

## Push notifications (Gmail watch and Pub/Sub)

Without Pub/Sub configuration, Gná polls only. To receive earlier wake-up hints
from Gmail, configure a Google Cloud Pub/Sub topic and pull subscription with a
service account JSON key that has `roles/pubsub.subscriber` on the subscription
(and grant Gmail publish access on the topic). The topic has to be in the same
Google Cloud project as the OAuth client from `gna google client set`:

```sh
gna gmail pubsub set --topic projects/PROJECT/topics/TOPIC \
  --subscription projects/PROJECT/subscriptions/SUBSCRIPTION < sa-key.json
gna gmail pubsub show
gna gmail pubsub remove
```

`gmail pubsub set` encrypts the service account key in the database and never
prints it. `serve` picks up changes at the next `reload_interval` without a
restart and listens on no port (it pulls from Pub/Sub outbound).

- `serve` registers and renews one Gmail `watch` per Google connector that has
  active Gmail subscriptions, filtered to the labels watched on that account.
  It uses the existing `gmail.metadata` scope and needs no extra Gmail scope.
- `serve` renews a watch when 48 hours or less remain before it expires, or
  when the topic or watched labels change.
- If a watch cannot be renewed and has 24 hours or less left, Gná writes one
  `watch_expiring` notice. If the watch expires, Gná writes one `watch_expired`
  notice, even if the next reload renews it. If the first registration fails,
  Gná writes one `watch_failed` notice, which asks you to check the topic's
  project and publish access. Gná records each watch notice and its marker in
  one transaction, so a restart does not write it twice. A refused change of the
  topic or the watched labels counts as a failed first registration, even while
  the old watch still runs. Renewal clears the error and resets the alert state
  once the new expiration is past the warning window.
- While every subscription of an account is paused, Gná does not renew its
  watch. It still writes the `watch_expiring` and `watch_expired` notices.
- If Gmail refuses a registration or renewal, `serve` tries again at a later
  reload. The wait starts at `backoff_base` and doubles up to
  `backoff_max`, so after you fix the cause it can take that long until the
  next try. Restarting `serve` tries at once. Registration runs beside the
  reloads, but one account at a time: an account that Gmail does not answer for
  can delay the registration of the others by several minutes. It delays no
  polling.
- If pulling from Pub/Sub keeps failing for as long as the
  [outage threshold](health.md#what-counts-as-an-outage), Gná writes one
  `push_failed` notice for each account with a Gmail watch. The next one can
  only follow after Pub/Sub has answered a pull again. The time starts again
  when `serve` restarts or the Pub/Sub settings change. Until then the failure is only in the log of `serve`;
  `gna status` and `gna health` do not show it.
- Pub/Sub holds a pull open while there are no messages, so 90 seconds without
  an answer are not a failure. They do not end one either, but after five such
  pulls in a row Gná takes the mailbox for idle and forgets the failure. Gná
  therefore does not notice a Pub/Sub that accepts connections and never
  answers. Polling still catches the mail.
- Push notifications are hints only. Gná still reads Gmail history from its
  durable cursor, deduplicates reported messages and keeps polling every
  `poll_interval` as a fallback. If push stops or misses mail, fallback
  polling catches it and records the count of newly caught messages for
  [`gna health`](health.md).

## Sender, subject and automatic replies

For each new message Gná asks Gmail for six headers: `From`, `Subject`,
`Auto-Submitted`, `X-Autoreply`, `X-Autorespond` and `Precedence`. It stores
four fields with the event:

| Field | Meaning |
|---|---|
| Sender | `Name <address>`, or only the address |
| Subject | The decoded subject |
| Automatic reply | `yes`, `no` or `unknown` |
| Received | When Gmail received the message, not the date the sender wrote in it |

When an event lists several messages, the fields describe the one that
Gmail received last and that is not marked as an automatic reply. If all of
them are, they describe the one received last. The order in which they got the
label does not matter. An automatic reply therefore does not hide a person's
reply that came in the same poll.

`yes` means a header says that the message is an automatic reply:
`Auto-Submitted: auto-replied`, `X-Autoreply`, `X-Autorespond` or
`Precedence: auto_reply`. `no` means Gná read the headers and none says so,
which is what mail from a person looks like, but also an automatic reply that
does not mark itself. `unknown` means that Gná could not read the headers, or
that `Auto-Submitted` has another value. One such value is `auto-generated`:
it marks automatic mail, but not whether that mail is a reply.

Whoever sends the mail chooses the sender and the subject, and both can be
forged. Gná shortens each to 500 characters and removes control characters and
invisible formatting. It does not write them to its log and does not use them
to decide what is new.

If Gmail refuses to return a message, for example because it was deleted, Gná
records the event with an empty sender and subject, `unknown` and no date. If
Gmail does not answer or limits the rate, the poll fails and is tried again.
Once the last successful poll is too old by the
[outage threshold](health.md#what-counts-as-an-outage), the event is recorded
without the fields, and Gná does not fill them in later. Events from before
version 0.2.0 do not have them either.

## When Gmail no longer has the history

Gmail keeps its change history for a limited time. If a cursor is older than
that, Gná resyncs:

1. It lists the label, newest first, and reports the messages it has not
   reported before that arrived after the last successful poll, minus
   `resync_skew` (24 hours by default).
2. It stores the events and a fresh cursor.
3. It writes a `cursor_expired` notice.

A resync reads at most the 1,000 newest messages of the label. If more than
that arrived during the gap, the older ones are not reported, and a second
`cursor_expired` notice says that older mail may be missing.

A resync does not find everything. Older mail that got the label during the
gap is not reported, and neither is mail that lost the label again before the
resync. If the clock of the machine was set back since the last successful poll,
Gná starts from the present time instead, and mail from before that can be
missing. `gna health` then shows `may be missing`.

A message that Gmail refuses to return, or still does not return once the last
successful poll is too old, is reported without its details, as
[above](#sender-subject-and-automatic-replies). Gná cannot see its date, so it
can be older than the gap. Any number of messages can be refused this way. But
if more than three get no answer, or one gets none and no other could be read,
the resync fails and is tried again, as it does without access. If
`serve` stops between steps 2 and 3, the notices are lost, but no events are.

## Check before you rely on it

```sh
gna subscription check
gna poll --once --dry-run
```

`subscription check` reads only the database. For each active subscription it
prints `ok` with its account, label, trigger and destination (`shadow` or the
Huginn address), or `paused` with the reason. It exits with an error if any
would not run.

`poll --once --dry-run` also reads Gmail once for each subscription and lists
the events a poll would record. For a subscription without a cursor it shows
the position `serve` would take as its baseline.

Neither moves a cursor, records an event or calls Huginn.

## See what happened

```sh
gna status
gna events --identity personal --subscription billing --status shadow --limit 20
gna notices --identity personal --limit 20
```

`status` shows each subscription's cursor and when it last synced, its number
of events per status, the sinks and a count of connectors. `events` and
`notices` show the newest first, 20 unless `--limit` says otherwise. All three
only read.

An event's status is `shadow` (recorded in Shadow mode, or cancelled by
archiving), `pending` (waiting to be sent), `delivered` or `failed`
([manual retry required](huginn.md#delivery-and-retries)). A notice is one of
`subscription_paused`, `cursor_expired`, `connector_revoked`,
`watch_expiring`, `watch_expired`, `watch_failed`, `push_failed` and `delivery_failed`.

`events` also shows the sender, subject, automatic reply and received time.
[`gna health`](health.md) shows when polling worked over a period.

`serve` also logs one JSON line with the message `detected` for every event.

Gná never deletes events, notices or outages, and has no command that does.

## Change a subscription

```sh
gna subscription list [--identity personal] [--all]
gna subscription update personal:billing --label Label_456 --if-version 1
```

`update` takes `--account`, `--label` and `--trigger`. Every change raises the
subscription's `version`, which `list` shows. With `--if-version N` a command
fails if the subscription is no longer at that version, so two people cannot
overwrite each other without noticing.

Changing the label or the account starts a fresh baseline at the next poll.
Mail that arrived in between is not reported. Changing only the trigger keeps
the cursor. Events that are still pending go to the trigger they were recorded
under. The source cannot change.

## Stop, restart and archive

```sh
gna subscription disable personal:billing      # stops it and clears its cursor
gna subscription enable personal:billing       # takes a fresh baseline
gna subscription archive personal:billing      # final; cancels unsent events
```

All three accept `--if-version`.

A disabled subscription has no cursor, so mail labelled while it was disabled
is not reported after you enable it.

An archived subscription cannot be changed or brought back. It disappears from
`list` unless you pass `--all`. Its slug is free again. A new subscription that
takes the slug starts with a baseline of its own, and what the archived one
reported does not hold it back.

Pending events are sent only while their subscription runs. They wait while it
is disabled or paused. Archiving cancels them: they stay in `gna events` as
`shadow`, with the reason under `LAST ERROR`. An event that is being sent at
that moment may still reach Huginn, but Gná does not try it again.

## Paused subscriptions

An active subscription pauses when it cannot run: its connector is missing,
revoked, removed or owned by another identity, the connector lacks the
`gmail.metadata` scope, or this build cannot read what the subscription
stores.

A paused subscription keeps its cursor and resumes by itself once the cause is
fixed. Gná writes a `subscription_paused` notice when the pause starts, when
its reason changes, and again each time `serve` starts while it lasts.

When Gná cannot read its own database for a moment, nothing pauses. Running
subscriptions keep running, and `serve` tries again at the next reload.

A poll that fails for another reason, such as an error from Gmail, is retried
after `backoff_base`, doubling up to `backoff_max`. The cursor stays
where it was. These failures appear in the log of `serve`. If they last until
they count as an [outage](health.md), Gná also writes one `subscription_paused`
notice with the error, although it keeps trying.
