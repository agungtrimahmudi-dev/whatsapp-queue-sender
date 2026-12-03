# WhatsApp Queue Sender

A small Node service that reads a message outbox from Supabase and delivers each
row over WhatsApp using a dedicated gateway number. It is deliberately
single-purpose: take one queued message, send it, record the result, wait, repeat.

This is a reference implementation. Credentials, numbers, event names and the
Supabase project are placeholders. No `.env`, session material or real message
content is included.

## The problem

Sending an individual QR or document to a list of people by hand is slow, and
automating it naively breaks in four specific ways — each of which this service
was written to fix:

- Duplicate sends. A reconnecting loop that restarts itself spawns a new polling
  loop on every reconnect, so the same job gets picked up twice.
- Phantom failures. Sending before the socket is actually open throws, and the
  row gets marked failed permanently even though the number is fine.
- Invalid recipients. `0889...@s.whatsapp.net` is not a valid JID; the number has
  to be normalised to international form first.
- No recovery. A row that failed for a transient reason stays failed forever.

## What this does

One polling loop, started once.
  The loop lives at module top level rather than inside the connect handler, so a
  reconnect cannot add a second parallel loop.

Send only on an open socket.
  Jobs are claimed only when the connection state is genuinely open. Otherwise the
  row stays queued instead of being burned by a guaranteed failure.

Numbers normalised before send.
  Local `08...` format is converted to `628...` and validated, so a malformed JID
  never reaches the transport.

Failure is reversible.
  `--requeue` moves failed rows back to queued, so a transient outage does not
  require manually editing the database.

Pacing is explicit.
  `SEND_DELAY_MS` between sends and `POLL_INTERVAL_MS` between polls, because
  delivering a burst to WhatsApp is the fastest way to get a number flagged.

## Configuration

Copy `wa-gateway/.env.example` to `wa-gateway/.env` and fill it in:

```sh
SUPABASE_URL=https://your-project.supabase.co
SUPABASE_SERVICE_ROLE_KEY=...      # server-side only, never in a browser
SEND_DELAY_MS=8000
POLL_INTERVAL_MS=10000
EVENT_NAME=Sample Event
GATEWAY_NUMBER=6281234567890
```

The service role key bypasses row-level security, which is why it belongs in the
env file of a server process and nowhere else.

## Running

```sh
npm install
npm start              # pair via QR on first run, then poll
node wa-gateway/index.js --requeue   # move failed rows back to queued
```

First run prints a QR in the terminal. Scan it with the gateway phone, not a
personal number. Session material is written to `auth_info/`, which is gitignored.

## Known limitations

- Single instance only. Two instances would both claim the same queue unless the
  claim is made atomic in the database; there is no distributed lock here.
- Delivery is at-least-once. A crash between send and status update can resend one
  message on restart.
- No retry backoff ladder. A failing row goes back to the queue and is retried on
  the same fixed interval.
- WhatsApp policy risk is real and unmitigated: this sends from an unofficial
  client, so a number can be limited or banned regardless of pacing.

## License

MIT, see [LICENSE](LICENSE).
