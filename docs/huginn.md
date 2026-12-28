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
address where Huginn itself answers. After any other answer, or none within 60
seconds, the event stays `pending`. Gná counts the attempt and keeps the
error, and both appear in `gna events`.

Gná tries pending events again after every poll of their subscription, with the
same `Idempotency-Key` and no limit on attempts. Huginn can receive the same
event more than once, for example when its answer was lost, and the key is how
it tells them apart.

Gná reads Gmail first and then sends, each event at most once per poll. It
keeps recording new events while Huginn is down and sends them in order once it
answers.

When a request gets no answer at all, or the answer 429, 502, 503 or 504, the
subscription's other events for that trigger wait for the next poll, so that a
Huginn that hangs or is overloaded does not get one request per event. An event
that causes this every time therefore holds back the ones after it. After any
other answer Gná goes on with the next event.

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
