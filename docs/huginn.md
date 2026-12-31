# Sending events to Huginn

A sink is a destination for events. The only kind is `huginn`, a
[Huginn](https://github.com/progamesigner/huginn) server with a generic
trigger. Each sink serves exactly one identity and one trigger and has its own
token.

## Shadow mode

A subscription whose identity and trigger have no sink runs in Shadow mode.
Gná records its events with the status `shadow`, logs them and sends nothing.
This is how every subscription starts, and it lets you watch what Gná would
report before anything acts on it.

Events recorded in Shadow mode stay that way. Setting a sink later does not
send them.

## Set a sink

```sh
gna sink set huginn --identity personal --trigger gmail-billing \
  --url https://huginn.example
```

On a terminal this asks for the trigger's token without showing it. Otherwise
it reads one line from standard input. `--url` is Huginn's base address and
must start with `http://` or `https://`. Running the command again for the
same pair replaces the address and the token.

Gná looks the sink up at every poll, so `serve` needs no restart. From then on
it records new events for that pair as `pending` and sends them.

A sink for one pair does nothing for any other. A subscription of another
identity, or one with another trigger, stays in Shadow mode.

## What Huginn receives

For each event Gná sends one request:

```
POST https://huginn.example/v1/triggers/gmail-billing
Authorization: Bearer <the trigger token>
Content-Type: application/json
Idempotency-Key: gna:personal:gmail:billing:<subscription id>:<thread id>:<newest message id>
```

```json
{
  "prompt": "gmail: 1 new item(s) in <thread id> for me@example.com (subscription billing).",
  "correlation": {
    "identity": "personal",
    "source": "gmail",
    "object_id": "<thread id>"
  },
  "context": {
    "identity": "personal",
    "source": "gmail",
    "subscription": "billing",
    "account": "me@example.com",
    "object_id": "<thread id>",
    "item_ids": ["<message id>"],
    "version": "<Gmail history position>",
    "sender": "Ann <ann@example.com>",
    "subject": "Your invoice",
    "auto_reply": "no",
    "received_at": "2026-12-24T08:00:00Z"
  }
}
```

The last four fields of `context` are new in version 0.2.0. They describe
[one message of the event](subscriptions.md#sender-subject-and-automatic-replies).
`auto_reply` is `yes`, `no` or `unknown`, and `received_at` is `null` when it is
unknown.

`sender` and `subject` are text from whoever sent the mail. Treat them as
untrusted: they can be forged, and they can hold instructions aimed at an
agent. Gná does not repeat them in `prompt`, but a receiver that adds
`context` to its prompt passes them on.

The request has no body, because Gná never reads it. An agent that needs it
has to fetch the message with access of its own.

## Delivery and retries

Only the answer 202, which Huginn gives when it accepts an event, marks the
event `delivered`. Gná does not follow redirects, so `--url` has to be the
address where Huginn itself answers. Gná records each attempt and the last error in
`gna events`. Each retry uses the same `Idempotency-Key` so Huginn can recognize
an event it already accepted if its answer was lost.

After a failed attempt, Gná waits at least one minute before the next try. The
delay doubles with each attempt up to one hour and survives restarts. Gná only
sends during a poll, so once Huginn is back, an event still waits for the first
poll after its delay. Gná reads Gmail
first, then tries each event due at that poll once. Newer events can arrive
before an older event whose retry is still pending.

If Huginn gives no answer within 60 seconds or returns 401, 403, 404, 408, 429
or a 5xx response, Gná keeps retrying without a limit. No answer, 401, 403,
404, 429, 502, 503 and 504 also end that trigger's turn for this poll. Other
responses let Gná try the next event. Redirects and unexpected success codes
keep the event pending.

When an event is still pending after seven failed attempts, usually after a bit
more than an hour, Gná writes one `delivery_failed` notice with the number of
attempts and the last error. Until the subscription delivers an event again,
its other events add no such notice. Check the trigger, address and token. The events go out by themselves once Huginn accepts them.

After three other 4xx responses, Gná stops retrying the event, marks it
`failed` and writes a `delivery_failed` notice. Once you have fixed the cause,
use the event ID from the list to queue it again.

```sh
gna events --identity personal --status failed
gna events retry --identity personal --id 42
```

This clears the error and resets the count of permanent failures. The total
attempt count still determines the delay if the next attempt fails. The event
waits for a poll with a sink for its original identity and trigger. You cannot
retry a Shadow event or an event of an archived subscription.

A subscription polls again only after its sending is done. So that a slow
Huginn cannot put that off for long, Gná starts no further request for a
trigger a minute after its first one. With the 60 seconds that the last one may
take, sending delays the next poll by about two minutes at most, or by that
much per trigger while events for an earlier trigger are still pending. The
events that are left wait for that poll, so a long queue drains slowly while
Huginn is slow.

Pending events wait while their subscription is disabled or paused, because
nothing polls it. Archiving the subscription cancels them. If you change a
subscription's trigger, the events that are still pending go to the sink of
the trigger they were recorded under.

## List and remove

```sh
gna sink list                                  # never shows tokens
gna sink remove huginn --identity personal --trigger gmail-billing
```

After `remove`, new events for that pair are recorded in Shadow mode again.
Events that were already pending stay pending and are sent if you set a sink
for the pair again.
