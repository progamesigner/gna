# Google accounts

A connector is one Google account that you authorized Gná to read. It belongs
to one identity, a name you choose for whoever owns the account. Gná stores
the account's refresh token in its database, encrypted.

## What you need from Google

- A Google Cloud project with the Gmail API enabled.
- An OAuth client of the type "Desktop app" in that project. Gná sends the
  browser back to an address on `127.0.0.1`, which Google accepts only for
  this kind of client.

Google's documentation says that refresh tokens expire after seven days while
the project's consent screen is in "Testing". When that happens, Gná marks the
connector [revoked](#when-google-stops-accepting-a-token).

## Store the OAuth client

```sh
gna google client set --id CLIENT_ID
```

On a terminal this asks for the client secret without showing it. Otherwise it
reads one line from standard input. A database holds one Google client.
Running the command again replaces it, and no command removes it.

## Authorize an account

```sh
gna connector add google --identity personal --account me@example.com
```

| Flag | Meaning |
|---|---|
| `--identity` | The owner. Lowercase letters, digits, `_` and `-`, starting with a letter or digit, at most 64 characters |
| `--account` | The Google account to sign in as |
| `--scope` | A scope to request. Repeat it for more. The default is `gmail.metadata`, the only one Gná needs. A short name stands for `https://www.googleapis.com/auth/` plus the name |
| `--listen` | Where to wait for the browser. The default is `127.0.0.1:0`, a free port |

The command prints a Google consent address. Open it in a browser and sign in
as that account. Google then sends the browser to the listener and Gná prints
`Connected google:me@example.com`.

Gná keeps the grant only when all of this holds:

- Google confirms that the signed-in address is the account you named, and
  that the address is verified.
- The grant carries every scope you asked for.
- The grant carries no other scope, apart from the ones Google adds to read
  the address. An older, broader grant for the same client is refused. Remove
  it at <https://myaccount.google.com/permissions> and try again.
- Google returned a refresh token.

### From a pod or over SSH

When Gná runs on another machine, the browser cannot reach the listener.
There are two ways to finish.

Paste: run the command with a terminal, for example
`kubectl exec -it POD -- /gna connector add …`. The browser's last page will
not load. Copy the whole address from its address bar and paste it into the
terminal. Only the query part is needed, and it works once.

Forward the port: choose a fixed port with `--listen 127.0.0.1:8085`, then
forward it with `kubectl port-forward POD 8085:8085` or
`ssh -L 8085:127.0.0.1:8085 HOST`. The browser then reaches Gná directly.

A listener on `0.0.0.0` still sends Google a `127.0.0.1` redirect.

## One account, one identity

An account stays with the identity that first added it. Adding it again under
the same identity replaces the token and makes the connector active. Adding it
under another identity fails.

A subscription can only read a connector owned by its own identity. The
commands check this, and the database refuses anything else with a foreign key
on both columns.

## List and verify

```sh
gna connector list
gna connector verify                          # every connector
gna connector verify google:me@example.com    # only this one
```

`list` shows each connector as `google:ADDRESS` with its identity, status,
when it was last verified and its scopes. It never shows tokens.

`verify` contacts Google. It refreshes each token and checks the account and
the scopes again. It prints `ok` or `FAIL` with the reason for each connector,
and exits with an error if any failed.

## When Google stops accepting a token

When Google refuses a refresh token, Gná marks the connector `revoked`. Unless
`connector verify` was the one to find out, there is also a
`connector_revoked` line in `gna notices` with the command to run. The connector's subscriptions pause
and keep their cursors. If you have already authorized the account again when
Google refuses the old token, the connector stays active with the new one.

Run `gna connector add google` again with the same identity and account. The
subscriptions resume by themselves within `reload_interval` and catch up
from their cursors. After a long break Gmail may no longer have the history,
and then [a resync](subscriptions.md#when-gmail-no-longer-has-the-history)
decides what is reported.

## Remove an account

```sh
gna connector remove google:me@example.com
```

If no subscription or notice refers to the connector, Gná deletes it.
Otherwise it erases the token and marks the connector `removed`, and its
subscriptions pause.

This does not end the grant at Google. Do that yourself at
<https://myaccount.google.com/permissions>.

## How the secrets are stored

The OAuth client secret, each refresh token and each sink token are encrypted
with AES-256-GCM under the `secret_key` before they reach the database. Each
value is tied to its own row, so a value copied to another row does not
decrypt. [Deployment](deployment.md#the-secret-key) covers the key.
