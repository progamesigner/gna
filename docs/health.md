# Sync health

`gna health` shows when polling worked for each subscription, when it did not,
and why. Use it to decide whether a period can be trusted, for example a week
in which you compare what Gná reported with your mailbox.

```sh
gna health
gna health --identity personal --from 2026-12-24 --to 2026-12-31
```

Without `--from` and `--to` the period is the last 7 days. Both take a date,
which means midnight UTC, or a time such as `2026-12-24T08:00:00+08:00`.

```
2026-12-24T00:00:00Z to 2026-12-31T00:00:00Z

SUBSCRIPTION      ACCOUNT         STATE  LAST SYNC             COVERED  GAPS  LONGEST  FALLBACK
personal:billing  me@example.com  ok     2026-12-30T23:58:10Z  99.20%   1     1h20m0s  0

Gaps:
SUBSCRIPTION      START                 END                   IN PERIOD  CAUSE    MAIL  DETAIL
personal:billing  2026-12-26T03:10:00Z  2026-12-26T04:30:00Z  1h20m0s    no_poll  late
```

The command only reads the database, so it also works while `serve` is
stopped. It shows active and disabled subscriptions, not archived ones. It
does not judge the period. A period without any gap shows `100.00%`, and any
gap at all makes it less. Time in two gaps at once counts once.

Gná sends no message about outages. One in which polls fail also leaves a
[notice](subscriptions.md#paused-subscriptions) in `gna notices`. One in which
`serve` was only stopped does not.

## What counts as an outage

An outage runs from the last successful poll to the next successful one. Gná
records one when no poll succeeds for more than 10 minutes, or for more than
twice `poll_interval` if that is longer. With the default interval, one
failed poll whose retries succeed within that time is no outage: the next poll
continues from the cursor and misses nothing.

Three kinds of gap are recorded however short they are, because the next poll
cannot continue from the cursor: Gmail no longer has the history, the
subscription was disabled, or its label or account changed.

`serve` looks for outages at every reload. With the default settings an outage
is recorded about 11 minutes after the last successful poll, so within 15
minutes while `serve` runs. That does not hold with a `poll_interval`
longer than 5 minutes, since the threshold grows with it, or with a
`reload_interval` of several minutes.

Gná dates everything by the clock of its machine. If that clock was set back
by more than a minute since the last successful poll, Gná cannot tell how long
ago that poll was, so it records an outage with the cause `clock_back`. Its
start and length are not reliable, and it can have no length at all. A clock
that was set forward makes a gap look longer than it was.

While `serve` is stopped nothing can record the outage, so `gna health` works
it out from the last successful poll. It uses `poll_interval` from the settings
file for that, so run it with the same file as `serve`. The record is
written when `serve` starts again. An outage that is open when `serve` stops
stays the same record after a restart.

## Reading the output

| State | Meaning |
|---|---|
| `ok` | No outage now |
| `failing` | An outage is open |
| `disabled` | The subscription is disabled, which counts as a gap |
| `waiting` | It has never been polled successfully |

A gap can have several causes. They are listed in the order Gná saw them, and
the first one began it.

| Cause | Meaning |
|---|---|
| `no_poll` | No poll finished and Gná knows of no error. `serve` was stopped, its machine slept, or a poll hung. Gná cannot tell which |
| `access_revoked` | Google refused the account's authorization. Run `gna connector add google` again |
| `paused` | The subscription could not run for another reason, see `gna subscription check` |
| `cursor_expired` | Gmail no longer had the history, and Gná [resynced](subscriptions.md#when-gmail-no-longer-has-the-history) |
| `read_failed` | Polls failed. `DETAIL` has the last error |
| `disabled` | Someone disabled the subscription |
| `changed` | The label or account changed, and the new one started from a fresh baseline |
| `clock_back` | The clock was set back, so the time since the last successful poll is unknown |
| `no_record` | The time before the first successful poll, or before the upgrade to version 0.2.0 |

`MAIL` says what the poll that ended the gap caught up on:

| Mail | Meaning |
|---|---|
| `late` | Gná continued from the cursor. Every change in the gap was read, only later |
| `new mail late, labels on older mail may be missing` | A resync found the mail that arrived in the gap and still had the label. It cannot find older mail that got the label in the gap |
| `may be missing` | Gná could not catch up fully. A resync may still have found some mail |
| `not known yet` | The gap is still open |

If you use a label of your own to check what Gná reports, a gap with either
`missing` value can hide a message that you labelled during it.

After a resync, `MAIL` also shows, for example, `recovered items: 2, missed: unknown`.
Gná counts the distinct message IDs it first recorded for this subscription
during that scan. Two messages in one thread count twice even when they make
one event. Repeated pages and messages already recorded count nothing.
The count covers the whole scan even if only part of the gap falls in the
period. Older records without a measurement show no count.

Treat this as a lower bound. Even a count of zero leaves the number missed
unknown. A page limit, a clock that went back or a label added to older mail
can hide messages. One message can match several subscriptions, so adding
their counts can count it more than once.

## Fallback catch-ups and Gmail watches

`FALLBACK` counts distinct newly recorded messages that periodic fallback
polling caught during the period while Gmail Pub/Sub push hints were
configured. Messages found by a push hint count as 0, and polling-only setups
always show 0. Replayed history ranges and dry runs add nothing.

A retry of a read that a hint started still counts as hinted. After a restart,
the first read counts as a poll, so mail that arrived while `serve` was stopped
adds to `FALLBACK` even when its push hint was fine.

When any Gmail watch is on record for the selected identity, `gna health` also
prints a `Watches:` table with each connector's state (`ok`, `expiring`,
`expired` or `failed`), expiration time, last renewal time and last renewal
error. Like outages, the watch state is computed from the stored expiration
time, so it stays current even while `serve` is stopped. A watch is `expiring`
in its last 24 hours.
