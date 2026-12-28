# DreamGate

An LLM gateway: virtual API keys in front of any OpenAI-compatible upstream, with live
usage tracking per key, per user, and in total.

Written in Rust (tokio + axum), single binary, SQLite for usage history. No external
services.

## Run

```sh
cargo run
```

Then open <http://127.0.0.1:8787/>. The server binds every interface by default, so clients on the
network can reach the same port. Accounts sign in with a username and a password; there are
no email addresses. The first account to register is the admin; everyone after that is a normal
user. An admin is the only one who can change an account, and sees every key, by its hint rather than
the key itself, and every account; users see their own. An admin can also make an account directly,
with a username and a daily limit, while self-registration is closed — the admin is given a one-time
setup code for it, and the person chooses their own password when they sign in with that code.

A database written before this change is migrated on start: the stored display name becomes the
username, the email column is dropped, a password column that was required is rebuilt so it can be
left empty, the approval flag is added, the `max_concurrent` column is added to connections and left
empty for the rows written before it, the setup code columns (`setup_code_hash`,
`setup_code_expires_at`) are added to accounts and left empty, an `expires_at` column is added to
keys and left empty, so a key written before it does not expire, the `daily_token_cap` and
`monthly_token_cap` columns are added to keys and left empty, so a key written before them has
neither limit, a `kind` column is added to connections with `openai` as its value, so a connection
made before it is sent what it was sent before, the `model_overrides` table is added empty, so every
model is described by what its engine says until an admin sets something, that table's `disabled` and
`private` columns are added off, so every model stays offered to everyone, a `last_models` column is
added to connections empty and filled from their next check on, the `model_access` table is added
empty, so a private model stays with the admins until it is given to someone, and existing accounts keep
their limits and are enabled by default. A connection row with no `max_concurrent` keeps its meaning: it never stated a
capability, so the default applies to it, which is not the same as a capability of one. An account
with no setup code keeps its meaning too where it has a password, which it signs in with as before;
one made by an admin before setup codes that never got a password can no longer be claimed by
whoever signs in first, and waits for an admin to give it a code. A table that has to be rebuilt for
this is rebuilt in one transaction, so a start that stops partway, on a full disk or in a crash,
leaves that table as it was, and the next start migrates whatever is still in an older shape; each step
reads the shape before it acts, so one that already finished is not run again. A new table that an older start left
beside the old one when it stopped is dropped and made again from the old one, which still holds every
row. The indexes on the usage table are made after the migration, so a rebuild does not leave them out.

Environment variables:

- `DREAMGATE_ADDR` — listen address, default `0.0.0.0:8787`. The dashboard address printed at start is this
  address, or loopback of the same family when it binds every interface
- `DREAMGATE_DB` — SQLite path, default `data/dreamgate.db`
- `DREAMGATE_DB_POOL` — how many requests can be at the database at once, default 16
- `DREAMGATE_MAX_CONCURRENT` — how many requests the gateway takes at once in total, default 32
- `DREAMGATE_MAX_CONCURRENT_PER_CONNECTION` — the default for a connection that has not stated its own
  capability, default 8
- `DREAMGATE_CONNECT_TIMEOUT_SECS` — how long a connection to an upstream is allowed to take before it is
  given up on, default 10
- `DREAMGATE_REQUEST_TIMEOUT_SECS` — the deadline for a single answer, default 120 as it was before. It is not
  applied to a stream: a stream has no known end and is bounded by silence instead.
- `DREAMGATE_STREAM_STALL_SECS` — how long a stream may go without producing anything before it is closed as a
  dead connection, default 120
- `DREAMGATE_SHUTDOWN_GRACE_SECS` — how long the requests in flight are given to finish when the process is told
  to stop, default 30 (see Stopping). Like the other numbers here, 0 is read as unset and gives the default
- `DREAMGATE_METRICS_TOKEN` — the bearer token a scrape of `/metrics` has to send, read without the spaces or
  line break around it. Unset or blank, the default, there is no `/metrics` at all (see Monitoring)
- `RUST_LOG` — which log lines are printed to standard output, in the usual form (`warn`,
  `info,dreamgate=debug`; a target named on its own, such as `dreamgate=debug`, turns every other one off),
  default `info`. At that level each request prints one access line, target `dreamgate::access`, which
  `dreamgate::access=off` turns off on its own (see Monitoring); what prints beside those is an error or a
  warning, such as a usage row that could not be written, which the key caps and daily limits then do not
  count either, an upstream that failed, with the whole chain of causes the client is not sent, a stream
  closed for going quiet, a failure answered with a reference, or a database statement that took longer than
  a second. The lines are coloured only when standard output is a terminal and `NO_COLOR` is not set

## Deploying

The binary serves the dashboard from `web/` under its working directory, so it runs from a directory that has
`web/` in it, and the database path is relative to that directory too unless `DREAMGATE_DB` is absolute. On
the command line, `dreamgate` with no arguments serves, `dreamgate backup FILE` writes a backup (below),
`dreamgate help` (or `-h`, `--help`) prints how it is used and exits with 0, and anything else prints the same
to standard error and exits with 2, rather than starting a server nobody asked for.

**Docker.** The `Dockerfile` at the root builds with the toolchain CI pins and runs as an unprivileged user,
uid 10001, with the database on the `/data` volume and a health check against `/health` on the default port:

```sh
docker build -t dreamgate .
docker run -d --name dreamgate -p 127.0.0.1:8787:8787 -v dreamgate-data:/data --stop-timeout 60 dreamgate
```

The port is published on loopback for a reverse proxy on the same host (below): published on every interface,
it is plain HTTP, passwords and session cookies included, and Docker's own rules open it past a host firewall. A
directory mounted at `/data` instead of a volume has to be writable by uid 10001. `docker stop` sends SIGTERM,
which starts the drain (see Stopping); the stop timeout has to be longer than the grace window plus fifteen
seconds — up to ten for the connections still open and five for the last rows — or Docker kills the process
while those rows are written. In Compose that is `stop_grace_period: 60s`.

`compose.yml` at the root runs the same container under Compose: the image built from this `Dockerfile` and the
container named `dreamgate`, with `restart: unless-stopped`, so a crash or a reboot brings the gateway back while
a stopped instance stays stopped. It publishes the port on every interface, not on loopback as the `docker run`
above does, and it keeps the database in `./data` beside the file, bind-mounted at `/data`; that directory has
to exist and be writable by uid 10001 before the first start, because Docker makes a missing one `root:root`, so
create it with `mkdir -p data && chown -R 10001:10001 data` as root on a fresh checkout. It stays on the host
when the container is removed, and `docker compose down` removes the container and leaves `./data` where it was.
`docker compose up -d` starts it once that directory is writable and `docker compose up -d --build` rebuilds it
after a change to the source or the `Dockerfile`.
The `setup.sh` script beside it does a full rebuild in one step: the image is built without cache, the
container is stopped, the replaced image is removed once the build has succeeded, and a new container is
started on the new image; a build that fails leaves the running container and its image alone.

The container the `docker run` above made has the same name, so it is stopped and removed before Compose starts;
its database is in the `dreamgate-data` volume, not in `./data`, so the two paths keep separate databases. To
keep the one the `docker run` made, stop it first (`docker stop dreamgate`), which drains it as the stop timeout
the run command gave it allows, rather than killing it with the last rows unwritten, then copy the directory
across (`mkdir -p data && docker cp dreamgate:/data/. data/`), remove the container (`docker rm dreamgate`), and
make the copy writable by uid 10001 as above. The volume keeps a second copy then, which `docker volume
rm dreamgate-data` removes if the `docker run` path is not used again.

A longer `DREAMGATE_SHUTDOWN_GRACE_SECS` than the default needs a longer `stop_grace_period` in `compose.yml`
too. `DREAMGATE_ADDR` is left at the image's `0.0.0.0:8787`: a gateway bound to the container's own loopback
would not receive what Docker forwards to it. Settings that are secrets are read from `dreamgate.env` beside
the file if it is there, which is kept out of the repository, rather than written into `compose.yml` itself.

**systemd.** `deploy/dreamgate.service` is an example unit: the binary in `/usr/local/bin`, the dashboard's
files in `/opt/dreamgate/web`, the database in the state directory systemd makes for the service, bound to
loopback for a reverse proxy in front, with `TimeoutStopSec` longer than the drain and the usual hardening.
Settings that are secrets go in `/etc/dreamgate.env`, mode 0600, which the unit reads if it is there.

**Behind a reverse proxy.** DreamGate does not terminate TLS itself, so a production instance that runs
directly on the host sits behind a proxy that does, with `DREAMGATE_ADDR=127.0.0.1:8787` so only the proxy
reaches it; in Docker the `docker run` above publishes the port on the host's loopback, and `compose.yml`
publishes it on every interface, which Docker's own rules open past a host firewall; publish
`127.0.0.1:8787:8787` there, or add a rule to Docker's own chain, to keep it to the proxy's path. Three things
matter to the proxy: it has to pass a stream on as it arrives rather than buffer it, it has to wait at least as
long as a stream may go quiet (`DREAMGATE_STREAM_STALL_SECS`) and as long as a single answer may take, which
sends nothing until it is done (`DREAMGATE_REQUEST_TIMEOUT_SECS`), both 120 by default, and it has to send
`X-Forwarded-Proto`, which is how the session cookie is marked `Secure`. Both kinds of event stream
already send `X-Accel-Buffering: no`, which nginx reads per response. Caddy does all of it as it is:

```
gateway.example.com {
    reverse_proxy 127.0.0.1:8787
}
```

nginx's defaults read a response for 60 seconds, buffer it, take bodies of 1 MB, and leave the scheme out, so
each is set:

```nginx
location / {
    proxy_pass http://127.0.0.1:8787;
    proxy_http_version 1.1;
    proxy_set_header Connection "";
    proxy_set_header Host $host;
    proxy_set_header X-Forwarded-Proto $scheme;
    proxy_buffering off;
    proxy_read_timeout 300s;
    client_max_body_size 2m;
}
```

The dashboard's files are sent with `Cache-Control: no-cache`, so a cache in front or a browser asks whether they
have changed before using what it kept, and the page names `app.js` and `style.css` with a fingerprint of their
contents (`app.js?v=…`), so an update shows at once even behind a proxy that keeps files for longer than it is
told, as Cloudflare does by default. The page itself must not be cached, and the query string has
to count as part of the address, which is how Cloudflare behaves unless a rule or its caching level says otherwise.

The gateway takes a request body of up to 2 MB (`BODY_LIMIT` in `src/lib.rs`), so `client_max_body_size` larger
than that only lets a proxy pass on what the gateway then refuses. `proxy_read_timeout` has to stay above both
time limits above if either is raised.

**Backups.** Copying the database file while the gateway runs is not a backup: with the write-ahead log, the
latest rows can still be in `dreamgate.db-wal` beside it, and a copy taken during a write is torn. `dreamgate
backup FILE` writes a consistent copy of the database in `DREAMGATE_DB` with SQLite's `VACUUM INTO`, while the
gateway runs or not. It does not create or migrate the database it copies. It makes `FILE` itself before
anything is copied into it and refuses one that is already there, an empty file or a link included, so an
earlier backup, or a file someone else left in a shared directory, is never written into; on Unix the copy is
readable by its owner alone from the moment it is made, and a copy that fails partway is removed, unless the
process is killed in the middle of it. On Windows it keeps the permissions of its directory. Treat a backup as a
secret: it holds every DreamGate key and every upstream key in the clear. With the systemd unit above,
`deploy/dreamgate-backup.service` and `deploy/dreamgate-backup.timer` take one a day into
`/var/backups/dreamgate`, which they make, and remove the copies older than two weeks; in Docker, `docker exec
dreamgate dreamgate backup /data/backup.db`, then `docker cp dreamgate:/data/backup.db .` to take it off the
container, and `docker exec dreamgate rm /data/backup.db`, which leaves the directory the database is in.

**Restoring.** Stop the gateway first, and make sure no `dreamgate.db-wal` or `dreamgate.db-shm` is left beside
the database: a database put in place under a write-ahead log that belongs to another one is how SQLite
databases are corrupted. Put the copy in place as `DREAMGATE_DB`, owned by the user the gateway runs as — with
the systemd unit, `chown "$(stat -L -c %u:%g /var/lib/dreamgate)" dreamgate.db`, because the user only has a
name while the service runs; in Docker, uid 10001 — and start the gateway again, which migrates the copy if it
was taken by an older version.

## Using it

1. In the dashboard, add a connection. Any OpenAI-compatible base URL works:
   llama.cpp (`http://127.0.0.1:8080`), Ollama (`http://127.0.0.1:11434`), vLLM, OpenAI,
   or anything else that speaks the same API. Optional per-connection API key and default
   model, and an optional `max_concurrent`: what that connection says it can take at once. This is stated
   through `POST /api/connections`; the page has no field for it and does not show it, so a limit set here is
   only visible in the API response. Left out, the default is used; a stated value has to be positive,
   because a capability of zero would admit nothing, which is not what leaving it out means.

   A connection has a type, `kind`, set when it is made: `openai`, the default, for any OpenAI-compatible
   endpoint; `opencode-go` for OpenCode Go, whose address is `https://opencode.ai/inference/go` and whose
   upstream key is a Go API key; or `mistral` for a strict Mistral-shaped target, also accepted as
   `mistral-vibe`, `vibe` or `strict`. OpenCode Go asks every client to name itself with a user agent of its own
   and to send a session that stays the same for each conversation, which it routes and caches prompts by,
   and it refuses a request without one. Every request the gateway sends such a connection — a request,
   single or streamed, a health check, and the list `/v1/models` asks the first connection for when no list
   has been read — therefore carries `User-Agent: DreamGate/1.0` and `x-opencode-session`: the session the
   client sent, passed on as OpenCode Go asks a client that forwards requests to do, or
   `ses_dreamgate_abc123` when the client sent none or sent it empty, which is always the case for a health
   check. That one session is shared by every client that sends none, so OpenCode Go reads all of them as
   one conversation; a client that keeps a session for each conversation, as OpenCode's own clients do,
   keeps its routing and its cache. The headers follow the connection a request is sent to, so a request
   that fails over from one type to the other is sent what the connection it reaches asks for. A connection
   of the plain type is sent neither header, even when the client sent a session, and nothing else from a
   client's headers is passed on. A `mistral` connection is sent a normalised request, because its target
   takes only the `system|user|assistant|tool` roles and the fields its schema defines, as the section on
   request bodies below describes. Its address is not filled in, because a Mistral deployment can sit
   anywhere. A type the gateway does not know is refused when a
   connection is made; one a newer version wrote is sent the plain API, which every type speaks, and
   listed as it was stored.
2. Create a key. A DreamGate key is what clients use — the upstream key stays server-side.
   Optionally bind a key to one connection, pin a model, give it an expiry, or set a requests-per-minute
   limit, a token cap over its life, and token limits for a day and for a month. `PATCH /api/keys/{id}`
   leaves a field it does not name as it is, and removes a binding, a pinned model, an expiry or any of the
   limits sent as null, so each can be removed without deleting the key; a name and whether a key is on
   cannot be cleared. A limit given as a number has to be at least 1, as when the key is made, and an empty
   model is no pin at all. A pinned model is the one chat and completions are sent with; an embedding keeps
   the model its client names, so a pin does not limit which embedding model a key can ask for. An admin can
   set a token limit for any account from the Accounts view; that limit counts the output tokens the account
   used in the current day, as recorded in the usage row, and resets at 00:00 UTC; it applies on top of a
   key's own cap, so a key cannot be used to work around it. Clearing the value clears the limit. A limit
   already stored keeps its number and counts output only. A key's own cap sums the input and the output
   together over the life of the key. A key can
   also have a daily and a monthly token limit (`daily_token_cap`, `monthly_token_cap`), the same sum over
   the current day and the current calendar month in UTC, from 00:00 on the first; a row from before either
   began counts toward neither, and a key that reaches one is answered 429 `token_cap` with a message that
   names it. A limit given as less than one is refused, on a key that is being made as on one that is being
   changed. Splitting the figures on the Overview does not change what any of these limits counts.

   Every answer to a request held against a limit, its key's or its account's, says what was left of its
   limits when the request was admitted, before it: `x-dreamgate-requests-limit` and
   `x-dreamgate-requests-remaining` for the requests in the minute, and `x-dreamgate-tokens-limit`,
   `x-dreamgate-tokens-remaining` and `x-dreamgate-tokens-window` (`key`, `key-day`, `key-month` or
   `account-day`) for whichever token limit has the least left, the account's daily limit included. Requests
   still running count by their estimated input toward the key's limits; the account's daily limit counts
   output only, which is not known until a request has finished. Once a fifth or less of that
   token limit is left, `x-dreamgate-budget-warning` says so in words. The warning names the limit by what
   it is, not by the key's name, so the header stays plain text. A request with no limit on its key or its
   account gets none of these, and neither does a request that is refused: it was never held, and its
   message names the limit it reached. The names are the gateway's own rather than the `x-ratelimit-*` an
   OpenAI client reads, because those mean a window of a minute.

   The limits hold when requests arrive together. The rows are written when a request ends, so on their own
   they cannot see a request that is still running; a request is therefore checked and held in one step, in
   the process, against what the rows said plus what they could not show yet. Each limit is read together
   with the highest row id at that moment, so the gateway knows which of the requests it holds that reading
   already counted. One is counted twice only between its row being written and its hold learning the row's
   id, the time the database's answer takes to come back, which can only refuse a request, never let one more
   through; and an account deleted in the middle of a check can give its newest rows' ids to new rows, which
   that check would take as counted. The per-minute limit counts the rows of the last minute, as it always
   did, plus the requests still running, so twenty requests at once on a key limited to two a minute are two
   admitted and eighteen answered 429 `rate_limit`, and a request counts from the moment it is admitted until
   a minute after its row. A restart empties what is held in the process, and the rows still count. A key's
   cap counts what the rows have recorded plus the input of the requests still running, as the gateway
   estimated it, because their output is not known until it has been generated; the account's daily limit
   holds nothing in flight, for the same reason. A refusal that counted such an estimate says how much of
   what it counted it was ("…, counting an estimated N input tokens of requests still in
   flight"). A limit the rows alone have reached is refused at once, with the reads after it skipped. A
   request turned away before it reaches a connection, at a full connection or a full gateway, is never
   recorded, so it gives back its hold. A request that reached a connection and has no row — a single answer
   whose client left while it waited, or one whose row could not be written — keeps its place in the minute,
   not in the caps, which are sums of the rows; a row is written on a task of its own, so a client that
   leaves while it is written does not cut it short. A limit set while requests are running counts them once
   their rows are written. If the rows took longer than ten seconds to read, which only a database under
   heavy load does, the request is answered 503 `unavailable` rather than checked against holds that may have
   been let go of in the meantime. A disabled account is checked before any of these, so its keys are
   answered 403 even when they are also at a limit.
3. Point a client at the gateway, for example OpenWebUI:
   - API base: `http://127.0.0.1:8787/v1`
   - API key: the DreamGate key
   - Model: whatever the key resolves to, or list them with `GET /v1/models`

```sh
curl -X POST http://127.0.0.1:8787/v1/chat/completions \
  -H "authorization: Bearer dreamgate_<your key>" \
  -H 'content-type: application/json' \
  -d '{"model":"qwen2.5","messages":[{"role":"user","content":"hi"}]}'
```

Beside chat completions, the gateway forwards `POST /v1/completions` and `POST /v1/embeddings` the same way —
the same keys, limits, routing, failover and recording — so a client's RAG embeddings and an editor's
autocomplete go through it as well. One thing differs for an embedding: it is sent with the model the client
names, because its vectors only mean something next to the ones the same model made, and a key's own model and a
connection's default, which are models that generate, fill in only when the client names none. When an upstream
reports nothing, the input is estimated from `prompt` and an editor's `suffix`, or from `input` (a string, a
list of strings, token ids, each id one token, or parts with a `text` field), or from `messages` for a server
that takes an embedding's input as chat; the output is estimated from the text a completion generated. An
embedding generates no text, so its row records none, and it is never streamed, so nothing about streaming is
added to its body. A row does not say which endpoint it came from, so the latency on the Overview and in
`/metrics` mixes quick embeddings with generations. An upstream's answer is passed on whatever its status, so a
connection that does not serve an endpoint answers a request for it with its own error, which is recorded like
any answer; with connections that serve different endpoints, bind the key that a client uses for embeddings to a
connection that serves them. Any path under `/v1` the gateway does not serve, `/v1` itself included, is answered
404 `not_found` in the error shape an OpenAI client reads, and a served path asked with a method it does not
take 405, rather than with the empty answer of the dashboard's file server.

Streaming works as a pass-through, so a client that expects SSE gets SSE. When an upstream reports
usage, DreamGate records those numbers; when it does not (several Ollama and llama.cpp builds), the
gateway estimates them and marks the row as estimated. When streaming, a target whose capability says it
understands the field is sent `stream_options: {"include_usage": true}` if the client did not set it, so
the upstream reports usage in its final chunk; that chunk is forwarded as it arrives, so a client doing
token accounting sees the numbers the upstream reported. A target that does not understand the field is
not sent it, and its stream is recorded from the estimate, with the row saying so rather than dropping
the usage silently. An embedding is never a stream, so nothing about streaming is added to its body.

The request body is shaped for the target it is being sent to, because OpenAI-compatible endpoints do not
all accept the same dialect. A connection's `kind` picks the capability that says what its target takes:
the plain `openai` kind takes the full OpenAI shape, so its requests are forwarded as the client wrote
them — `developer` roles and reasoning fields included — apart from the tool-call hygiene below, which
every target gets; a strict kind normalises before sending.
For `mistral` that means:

- `developer` is rewritten to `system` at every message index, not only the first, because a harness
  re-injects its instruction message mid-thread and fails at that index the same way.
- every `system` message, rewritten ones included, is hoisted to the front and merged into a single
  leading message, its text joined by a blank line, because a strict Jinja template refuses a system
  message that appears after a user turn; an instruction with no content at all is dropped rather than
  sent empty.
- fields the target does not know are removed rather than forwarded: `reasoning_effort`, `thinking`,
  `thinking_budget`, `cache_control`, `store`, `metadata`, `parallel_tool_calls` and `stream_options`.
  The list is part of the capability, so the next incompatible field is a line in `src/dialect.rs`, and
  a target that does accept them keeps them.

A tool call is kept hygienic for every target, plain or strict: an assistant message carrying tool
calls is sent `content: ""` instead of `null`, every call is followed by its `tool` message in call
order, and a call with no result is given an empty one. `tool_choice: "required"` is degraded to
`"auto"` where `required` is not accepted.

The caller's request is never changed: the payload sent to a connection is built from a copy of the
client's own request, so a rewrite for one target cannot leak into the next connection a failover tries.
Every rewrite is logged at debug level as one compact diff that names the target, the roles and fields
changed and the message indices, so the next dialect bug is diagnosable from the log.

If a target still refuses a request with a 400 or 422 saying the role is not one it knows, the gateway
retries once — never more — with the most conservative dialect it has, and if that is refused too the
answer is the target's status with the normalised diff in the message, so the mismatch is readable
without a packet capture. A validation error that is not about a role is passed on as it is.

When nothing names a model — none pinned to the key, no default model on the connection, and none in the
request — the request goes out without one, exactly as the client sent it, and the upstream answers with its
own default. DreamGate does not put a name of its own in its place. The row for such a request, when a
connection answered it, whatever the status, records the model as `unknown`, because what is recorded is the
model the gateway sent, not the one the upstream answered with. A request that no connection answered, because
every one it was sent to failed before answering, records the model the key pins or the request names — for an
embedding, the one the request names first — which here is none: its row has no model, the Activity table shows
it as no model, and the usage by model counts it under `unknown`.

An estimate counts everything the model produced, not only the answer. Reasoning models put their
working in `reasoning_content` (or `reasoning`) beside the reply, and that text is counted as
generated. So are the arguments of a tool call, whether an upstream sends them as a JSON string or
already parsed, because the model wrote them. The tool name is left out; a real tokenizer would count
it, so an estimate for a tool call sits below what an upstream reports. The Sandbox shows reasoning as
its own section above the answer when an upstream sends it.

Requests are recorded with the key, user, model, token counts, latency and status — except a request that
was turned away at a concurrency limit before reaching a connection, which is not recorded because nothing
crossed the gate — and connections are health-checked every 30 seconds, at most eight at a time. A key with no
connection routes to any enabled connection by priority, a key bound to a connection tries that one first while
it is enabled and the others by priority after it, and a connection that fails at the transport level falls over
to the next one. A connection whose last check marked it down is not skipped but tried last: the connections that
are not marked down are tried first, then the ones that are, each in that same order, and no connection is tried
twice for one request. A check is only every 30 seconds, so a connection marked down may be answering again, and
a request still reaches one when every connection is marked down.

Each check also keeps the model list the connection answered with, and requests are routed by it. An upstream's
answer is passed on as it is, a 404 for a model it does not have included, so a connection whose last list does
not name the model it would be sent — for a generation the key's own model, the connection's default, or the one
the client asked for, in that order, and for an embedding the one the client asked for first — is tried after
the others when another connection that would be sent the same model lists it. It is moved back rather than left
out, because a list is only read every 30 seconds and some servers answer to any name, and nothing is moved when
no connection that would be sent the model lists it, because then none is known to serve it better and moving
one back would only hand the request to another's 404. A connection whose default its list names keeps its own
place by it, and moves no other connection for a model it is not sent. The key's own connection is never moved:
binding a key is how a client is sent to the connection that serves it. A connection whose list has not been
read keeps its place, because nothing is known against it, and otherwise the order is the one above, with one
difference: a connection marked down whose list names the model goes ahead of one that is up and does not,
because it is the only one that may serve it. A model Ollama lists as `name:latest` is found by `name` as well,
and the other way round. A list is read whole or not at all: one in another shape, or with an entry that has no
id, is kept as no list rather than as the part that could be read. A connection that fails its check, or whose
list could not be read to its end, keeps the list it gave last.

The model list, `GET /v1/models`, is those lists merged: each model once, in the order of the key's connections,
and named (`owned_by`) after the first connection that is up and lists it, with the time it was made
(`created`) when that connection's list gave one. A connection whose list has not been read is left out of it,
because what it serves is not known, and one marked down is left out too, so a model only that one lists is not
offered at all: the list is what a client is given to choose from, and a model whose only server was not
answering is not one to offer. A model two connections list stays while either of them is up and is named
after the first of them that is, so a provider going down takes its own models out and leaves the shared ones,
and when every connection is marked down the list is empty. What is left out is only what is offered — a
request for a model the list leaves out still reaches a connection marked down, which is tried after the ones
that are not. When no connection's list has been read yet, the list is asked of the first connection in the
order, without falling over to the next, and passed on as it came but for the models hidden below (as an empty
list when some are hidden and it is in no shape they could be found in); that connection is given 4 seconds, or
the request deadline when it is shorter, because a client waits for the list before it can
offer a model. A list read only by a connection marked down counts as one that has been read, so the answer is then
the empty list rather than a list asked of a connection whose own was never read.

A model in the merged list also says what is known about it, in the fields OpenRouter uses, which is where a
client such as OpenCode reads them:

```json
{
  "id": "qwen",
  "object": "model",
  "owned_by": "llama",
  "context_length": 65536,
  "top_provider": { "max_completion_tokens": 32768 },
  "reasoning": { "supported_efforts": ["low", "medium", "high"] }
}
```

`context_length` is what one request may hold, input and output together, so for an engine that splits its
context over slots it is the share of one slot. Each value is read from what the engine says, in the same check
that reads the list, every 30 seconds:

- From the model's own entry in the engine's list: the context window from `context_length`, else `meta.n_ctx`
  (llama.cpp, where it is one slot's), else `max_model_len` (vLLM); the output limit from
  `top_provider.max_completion_tokens`, else `limit.output`; the levels from `reasoning.supported_efforts`.
- From `/props` of a llama.cpp server that runs one model: the levels its chat template takes, and the context
  window when the list had none. A llama.cpp router is not asked, because its `/props` describes no model and
  asking about one could load it, so the levels of its models are unknown. llama.cpp states no output limit.
- From `/health` of a Strata whose list has no context window for any model: `max_context`, which is one slot's,
  for the model it says it is running.

An admin can set any of the three by hand for a model, on the Connections page or with `PUT /api/models`
(`model`, `context_length`, `max_completion_tokens`, `supported_efforts`; the three are set together, and one left
out is no longer set). A value set by hand counts before the detected one, for that model on every connection. A
value neither gives is left out rather than filled in with a default, and so is one an engine states as 0. The
levels are `none`, `minimal`, `low`, `medium`, `high`, `xhigh` and `max`, the words a client knows.

The values are the ones of the model a chat request for that id would be sent, on the connection it would be sent
to first; when that connection does not list the model, another connection's values are not told in its place,
because the request does not go there. A key that pins a model, or a connection with a default model, sends that
one whatever the client names, so every id is then another name for it and is described as it. Which ids are
listed does not depend on this, except where a private model (below) is the one sent.

An admin can also hide a model, on the Connections page or with `PATCH /api/models` (`model`, and `disabled`,
`private` or both; one left out stays as it is). Both belong to the model's id, on every connection that lists it:

- A **disabled** model is left out of `GET /v1/models` for every key, an admin's included. That is all it does: a
  request that names it is still sent.
- A **private** model can only be used with a key of an admin's account, or of an account an admin gave it to.
  For any other key it is left out of the list, and a request that would be sent it is answered 403
  `model_not_allowed` before any connection is asked, whether the client named it, the key pins it, a connection
  has it as its default, or it stands among the fallbacks in OpenRouter's `models` or LiteLLM's `fallbacks`,
  `context_window_fallbacks` or `content_policy_fallbacks`. `name` and `name:latest` are the same model here. An
  engine that runs one model answers to any name with it, so for these keys a connection that lists a private
  model is only sent the other models it lists, and a request that names something else, or nothing, goes to the
  next connection or is refused. What a connection serves is known from the last list that named a model, so an
  engine that lists nothing while it loads is still kept back, and one whose list was never read is only kept
  from the private names. A model that picks among others on the upstream's side, as `openrouter/auto` does, can
  pick a private one, so make it private as well. An id is not listed when every chat request for it would be
  refused, because the key pins a private model or a connection's default is one; an embedding, which is sent the
  model it names, may still be answered. The account's role and what it was given are read with every request.

**Manage access** on the Connections page, or `PUT /api/models/access` (`model`, and `users` as the ids of
accounts), gives a private model to exactly those accounts besides the admins, who always have it; one left out
loses it with its next request. An id with no account refuses the whole list, and so does a model that is not
private. Making a model public forgets its list, so one made private again starts with the admins alone, and an
account that is deleted leaves every list.

The list is answered from what the last check stored and waits for no engine. An engine that stops answering keeps
the values it gave last, and they come back with its models when it is up again.

For OpenCode with the `opencode-models-discovery` plugin, `modelInfoFormat` has to be `openrouter`:

```json
{
  "plugins": ["opencode-models-discovery@2.6.0"],
  "providers": {
    "dreamgate": {
      "name": "DreamGate",
      "package": "@opencode/ai/providers/openai-compatible",
      "settings": {
        "baseURL": "http://127.0.0.1:8787/v1",
        "apiKey": "dreamgate_<your key>",
        "modelsDiscovery": { "enabled": true, "modelInfoFormat": "openrouter" }
      }
    }
  }
}
```

A level picked there arrives as `reasoning_effort` and is passed on unchanged, except to a `mistral` connection,
whose schema has no such field. The plugin reads the output limit only beside a context window, and fills in 32000,
or the context window when that is smaller, when there is none, which OpenCode then sends as the most the model
may generate; set the value by hand where that is too low.

A recorded row also carries what the engine said about the request itself, when it said anything:
the part of the prompt served from its cache, and how long reading the prompt took against how long
generating the answer took. An OpenAI-shaped server reports the cache hit as
`usage.prompt_tokens_details.cached_tokens`; a llama.cpp build reports the same things in `timings` as
`cache_n`, `prompt_ms` and `predicted_ms`. Either shape is read from wherever it appears, and timings
are stored as whole milliseconds. Not every engine reports any of it, so a field the upstream did not
report is stored as null and the Overview leaves that figure out rather than showing a zero — nothing in
these fields is estimated. The Overview shows a cache split only when some engine reported one, and the
generation speed is measured over the rows whose token counts an upstream reported, so a row counted by
the gateway's own estimate is not in it. A stream that ends because the client disconnected is still
recorded, with whatever the upstream had reported up to that point; the final usage chunk, which is
where a cache hit and the timings appear, is not seen, so a stream cut short before it is recorded as
estimated — the same is true of a stream closed by the stall window, where nothing was reported either. This is
covered: the mock upstream counts a stream that ends before its usage chunk as cut short, and the tests read
that as the client having gone away and as the connection having gone quiet.

A recorded request outlives the key it came in on. Deleting a key leaves its rows standing, so the
counters do not move when a key is removed; an activity row whose key is gone is marked key
removed.

## Concurrency

Requests are handled at the same time. The lookups for a key and its account, the request to an upstream,
the reading of a stream and the writing of the usage row are all async, and nothing in that path holds one
request behind another: no lock is held across an upstream request or across a stream. The locks in the
process — the presence counts and the streams in flight, the sign-in windows, the map of per-connection
limits, the two maps of counts `/metrics` reports, when the health check first found the pool in use, and the
requests held against a key's and an account's limits — are held for a few instructions and released before
anything is awaited, so they are plain mutexes rather than async ones: there is nothing to hold across an await,
the presence count is released from a `Drop`, which cannot await, and a stream's place on the list is released
in the step that sends its row or, for a stream that ends without one, from a `Drop`, neither of which awaits. A
stream runs on its own task, and the slots its request was given are returned when the stream ends, not when
the handler returned, so a long stream is counted as being in flight for as long as it is, and a request that
arrives while a single-slot stream is running is answered as full rather than made to wait.

Two numbers decide how much is taken at once, and a connection that states its own capability is admitted by
that number, because a limit is only useful if it is what the runtime can actually take:

- the gateway as a whole, `DREAMGATE_MAX_CONCURRENT`, default 32;
- each connection, `max_concurrent` on the connection, or `DREAMGATE_MAX_CONCURRENT_PER_CONNECTION`
  (default 8) for one that has never stated a capability.

Nothing is queued by admission: a request that cannot be admitted is answered at once, so a connection that
is full does not hold unrelated requests behind it — it is skipped, the key falls over to its next connection
as it always did, and a request that finds every connection it could use full is answered as an overload, 429
`connection_full`. A connection marked down is one a request could use, tried after the others, so when every
connection that is not marked down is full and one that is has a free slot, the request is sent there. If that
connection is down in fact, the answer is the 502 of a request that was sent and got no answer, recorded
like any other — its estimated input counts toward the key's cap, its day and its month, and the account's day
— rather than the 429 the request would otherwise have been given, and it can take up to the connect timeout,
or longer for a host that accepts and never answers, to find that out; the connections that were full are
named in that answer beside the one that failed. A request that finds the gateway as a whole full is answered
with 503 `overloaded`. Neither the 429 nor the 503 `overloaded` is recorded as usage, because nothing crossed
the gate; a request that was sent to a connection and failed there is recorded as it always was. An admission
that answered by queueing would hide the queue behind a long latency, so the overload is visible to the client
and a client that wants the request processed retries. Admission is checked after the key and the account
lookups, which is what the rest of the path has always done — a request turned away at a limit still reads
those two rows and still marks its account as generating for a few instructions — and a request can still wait
for a database connection, because the global limit is larger than the pool.

A stated capability can only be changed by writing it to the database, because the connection routes create,
list, delete and check; a value changed while the process is running takes effect on the next start, since a
semaphore that has already handed out permits cannot be resized.

The database pool is what bounds how many requests can be at the database at once, default 16
(`DREAMGATE_DB_POOL`). SQLite still takes one writer at a time, so writes are ordered by the database rather
than by the pool; the busy timeout of five seconds is what makes a concurrent write wait for its turn rather
than fail, and WAL, which is set on start, is what lets the reads run against the same file while a write is
happening. The connections the HTTP client keeps idle are bounded by the default per-connection limit rather
than by what an individual connection states, because the client is shared by every connection; a stated
capability bounds how many requests reach that connection, not how many sockets are kept for it.

The client is built without a total deadline, and that is the whole of the fix for a connection that dies
mid-generation. Reqwest measures one deadline from the moment a request starts connecting until the response
body has finished, and it does not reset per chunk, so a stream still producing an answer is cut in the middle
of it: a generation longer than the timeout ended as a dead socket on the client's side. What the gateway does
instead is give a single answer its deadline — 120 seconds, `DREAMGATE_REQUEST_TIMEOUT_SECS`, unchanged —
applied per request, where the end of an answer is known. That covers the model list as well, which is a single
answer and was bounded by the client's deadline before. A stream is bounded by silence instead:
`DREAMGATE_STREAM_STALL_SECS` (default 120) is how long a stream may go without producing anything before it is
treated as a dead connection rather than a slow generation, and the same window is applied to the wait for the
response head before any read happens. The window restarts after every read that arrives, so a stream that keeps
producing is never cut however long it takes, and one that goes quiet for less than the window is not a stalled
connection. A connection that has stopped answering does not hold its slot for the whole of its limit.

When the silence closes a stream, the stream is ended as an error rather than completed: on the wire a client
that already received a 200 sees the stream stop without the `[DONE]` line, which is what lets it tell an
incomplete answer from a finished one. The row is recorded as an estimate, because nothing was reported for a
stream that never reached its usage chunk. The connect timeout (`DREAMGATE_CONNECT_TIMEOUT_SECS`, default 10) is
a cap of its own now: a connection that cannot be made should be given up on in seconds, not in the time an
inference is allowed to take. The health check round keeps the fixed ten seconds it had before this change,
because a health check is not a generation.

A client that goes away mid-stream is dropped, and the drop reaches the upstream at once, also while the upstream
is quiet, as it is while it reads a long prompt: the stream task ends, the connection to the backend is released,
and the slots the request held are given back. That is not a failure of the connection. The row for that request
is still written, with what the upstream had reported up to the point it stopped.

Bcrypt is the one genuinely CPU-bound thing in the request path — a cost-10 hash takes tens of milliseconds,
which is long enough to hold the runtime worker an async handler is standing on while other requests are only
waiting. Hashing and verifying are therefore done on the blocking pool; the auth routes are not subject to
admission, so what bounds them is the blocking pool itself, which is tokio's default of 128 threads. The
health check round reads the connections once and checks them at once, bounded to eight, so a connection that
does not answer can only delay its own row now; the round is still bounded rather than unbounded, because a
health check is a request to a connection that may already be working. A round that stops on a panic is logged
and started again after the same 30 seconds, so health checking does not end with it.

### Stopping

A request that crossed the gate has been served, and billed by the upstream, so stopping the process must not
lose its row. The gateway listens for the signals from before it prints that it is listening, so a stop sent
once that line is printed is met by the steps below rather than by the signal's default, which ends a process at
once; a stop sent before then, while the database is opened and migrated, still ends it at once, with nothing
taken yet to lose. On Ctrl-C, or the SIGTERM a service manager or a container runtime sends, the gateway:

1. stops taking work: a request to the gateway that arrives is answered 503 `shutting_down` and not recorded,
   `/health` answers 503 `draining` so a load balancer stops sending requests here, and a dashboard's live stream
   ends, because it would otherwise hold the stop for as long as the page stayed open (the page reconnects to
   whatever comes next). The dashboard's own routes are still served.
   New connections are still accepted while the requests in flight drain, so a load balancer that has not yet
   stopped sending requests here reads those answers rather than a refused connection;
2. gives the requests in flight `DREAMGATE_SHUTDOWN_GRACE_SECS` (default 30) to finish on their own. A request
   that reached a connection gives its slots back only after its row is written, so this waits for every slot of
   the gateway to come back, which is every such request recorded. A single answer whose client leaves while it
   waits is the one exception, as it is at any other time: it is dropped with the client's connection and not
   recorded, so there is nothing to wait for;
3. if the window passes with requests still in flight, or a second signal arrives, ends them: a stream ends as
   an error, the way a stream closed for going quiet does, so a client can tell the answer was cut, and its row is
   written with what was known, as an estimate unless the upstream had already reported its usage. That holds for
   a client that has stopped reading as well, which the stop does not wait for. A single answer still waiting is
   answered 503 `shutting_down` and recorded with status 503 against the connection that was working on it and
   the model it was sent there with, its input estimated; the row reads the same as an upstream that answered 503
   itself. Neither is counted as a failure of the connection;
4. stops accepting connections, waits up to ten seconds for the open ones, and five more for the rows of what was
   ended, then closes the database, which checkpoints the write-ahead log, and exits with success. A client that
   keeps a connection open after its answer has ended does not hold the process. A third signal stops the
   process at once with exit status 1, without waiting for those rows, and logs how many were in flight; a
   second one after a drain that ended on its own changes nothing.

Whatever stops the process has to wait for all of that: the stop timeout of a service manager or a container
runtime — `TimeoutStopSec` in systemd, `--stop-timeout` or `stop_grace_period` in Docker and Compose,
`terminationGracePeriodSeconds` in Kubernetes — has to be longer than `DREAMGATE_SHUTDOWN_GRACE_SECS` plus
fifteen seconds, or it kills the process while the rows of what was ended are written. Docker's and Compose's
default is ten seconds and Kubernetes' thirty, so with the default grace window either has to be raised, or the
grace window lowered to fit.

A request that is cut or still unrecorded after all of that is logged as an error with the count.

## Monitoring

`GET /health` answers 200 `ok` when the database answers, within a second, a statement that reads a table, 503
`database unavailable` when it does not, with the reason logged, and 503 `draining` once the process has started
to stop. When every connection of the pool is in use and none comes free within a quarter of a second, it
answers 200 `busy` instead: that is a burst being served, the gateway admits more requests at once than the pool
has connections, and a 503 then would get a working gateway restarted in the middle of its streams. That lasts
as long as a query waits for a connection, 30 seconds: when the checks have found the pool in use for longer,
its connections are stuck rather than busy, the gateway's own requests are already failing with it, and the
check answers 503 `database unavailable`. It does not ask the connections either: an upstream that is down is
not a reason to restart the gateway in front of it, and the Connections view and `/metrics` say which one is
down. It needs no session, so a load balancer or an orchestrator can call it.

`GET /metrics` is a Prometheus scrape in the text format, there only when `DREAMGATE_METRICS_TOKEN` is set and
read with `Authorization: Bearer <that token>`; without the token it answers 401, and with no token set it
answers 404, because the gateway binds every interface by default; the token is compared without stopping at
the first byte that differs. The connections' health is read from the database for each scrape, and a database
that does not answer within a second leaves those lines out, with a warning logged, rather than holding the
scrape past a scraper's own timeout. The counts are of this run of the process, kept in memory and starting at
zero on a restart the way a Prometheus counter is expected to:

- `dreamgate_responses_total{route, status, type}` — every answer the gateway endpoints gave, with the error type
  it carried, so a refusal at a limit or a full connection, which is deliberately not a usage row, is counted
  here. A stream is counted by the status its head was sent with. A path under `/v1` that is not served is
  counted under `/v1/{*rest}`, or `/v1` and `/v1/` for those two, so a client cannot add a label for every path
  it makes up.
- `dreamgate_upstream_failures_total{connection}` — requests to a connection that failed before or while it
  answered, including the ones a request then fell over from and a stream cut midway by an error.
- `dreamgate_tokens_total{direction, source}` — the input and the output of recorded requests, with what an
  upstream reported (`source="reported"`) kept apart from what the gateway estimated (`source="estimated"`).
- `dreamgate_request_duration_seconds{streamed}` — a histogram of the latency of recorded requests, single
  answers and streams apart.
- `dreamgate_usage_write_failures_total` and `dreamgate_stream_stalls_total` — rows that could not be written,
  which the caps then do not count, and streams closed for going quiet.
- `dreamgate_in_flight`, `dreamgate_in_flight_limit` and `dreamgate_connection_in_flight{connection}` — the
  chat, completion and embedding requests admitted and not yet finished, for the gateway and for each enabled
  connection a request has reached since the start. The model list is not admitted that way, so it is not in
  them.
- `dreamgate_connection_up{connection}` — 1 when the last health check reached an enabled connection and 0 when
  it failed; a connection no check has reached yet is left out rather than reported as either, and so is one
  that is turned off, because no check reaches it.

Nothing is labelled by key or by account: those names are shown to an admin alone, and a label for each key
would grow without bound.

Each request also prints one access line at `info`, target `dreamgate::access`: the method, the path without its
query, the status and the time it took, which for a stream is the time to its head, when the answer is handed
on; the stream's own length is in its usage row. Nothing from the headers is written, so a key or a session
cookie does not reach the log.

## Dashboard

Open it at the address above. It is a no-build single-page app with seven views routed by the
URL hash (`#/overview`, `#/activity`, `#/keys`, `#/connections`, `#/connect`, `#/sandbox`,
`#/accounts`):

- **Overview** — the gate readout (client → key → upstream, following the key and the connection the
  last request actually used, which is not necessarily the first key, with that request's input and
  output tokens), the tokens the models generated as the headline figure for the whole gate, with the
  input tokens beside it as one number and a note saying how much of that input came from a prompt cache
  when any engine reported one. What was sent in is not counted as what was generated: an agentic client
  sends the whole conversation again on every turn, so the input figure is mostly repeats. The same pair
  for this account alone, so the generated figure is what this account produced and not what every
  account produced, then the rest of its figures including today's split into input and output, a
  "Right now" panel for who is online and generating, and the token rate per hour (input and output
  together, as it has always counted them) and requests per day for this account. Average prompt
  processing time and average generation speed appear only when an engine reported timings for some
  request, and the speed is measured over the rows whose counts an upstream reported rather than over
  estimated ones; when nothing reported timings those rows are not shown. Totals across accounts are in
  the Accounts view.
- **Activity** — the recorded requests, newest first, with each one's date and time in UTC, its input and
  output tokens, latency and status, fifty to a page with older pages loaded on request, plus usage by model
  for the eight models with the most tokens, input and output together, each split into the two: every
  account's for an admin, and otherwise this account's own. The requests can be narrowed
  by key, account (for an admin), connection, model, outcome — answered, or an error status — and whole days
  in UTC, both included; while a filter is set, a row that arrives is not put at the top, because it may not
  match. While none is set, rows that arrive go on top and the view keeps the newest 500, or, once "Load
  older" has been used, what it shows then and 500 more, so a page left open does not grow without end and a
  page the reader asked for stays until that many rows have arrived on top of it; the ones it lets go are
  still there with "Load older", and none are let go while an older page is being read. When filters are
  applied twice in a row, only the later read lands, and filters the server refuses are not kept in place of
  the ones before them. Signing out drops the rows and the filters, so whoever signs in next starts from their
  own. **Export CSV** downloads every request the filters on the form match, not only the pages shown,
  applying them first so a filter the server refuses, or a session that has ended, is reported on the page
  rather than as a failed download. The file has the account, key, connection, model, status, whether it
  streamed, whether the counts are the gateway's estimate, the tokens, the cache hit and the times; a figure
  nothing reported is an empty cell rather than a zero, and a name that starts like a spreadsheet formula is
  written with an apostrophe before it so it opens as text — at its start, after every `;`, at the start of
  every line in it, and after a quote that opens one of those parts, because a spreadsheet in a locale that
  separates lists with `;` splits the cell at a `;` and starts a new row at a line break, whatever the quotes
  say. The file is UTF-8 without a byte-order mark, which some spreadsheets need to be told when they open it.
  The history is `/api/stats/activity`, with `key`, `user`, `connection`, `model`, `outcome` (`ok` or
  `error`), `since` and `until` (`YYYY-MM-DD`), `limit` (a whole number from 1, fifty when left out and read
  as 500 above that) and `before` (the `next` the previous page gave); the file is `/api/stats/activity.csv`
  with the same filters. A member's history is its own account's, and asking for another account's is refused;
  a value left empty is left out, a value that cannot be read is answered 400 rather than ignored, and a
  parameter the history does not take is ignored.
- **Keys** — create, copy, rotate, disable and delete keys, with per-key usage split into input and output
  tokens (a key's token cap counts the two together), and a note when a key's binding points at a connection
  that is turned off. A key that is turned off stays listed and reads dimmer than the keys that work. The
  table is this account's own keys for anyone; under it an admin can pick another account, or all of them,
  and see those keys with the account each one belongs to. Each key says when it was last used — the time of
  its last recorded request, read from the usage rows, so a request refused before it was recorded and a
  model list do not count — and when it expires, if it does. A key can be given an expiry when it is made
  (`expires_at`, a date written `YYYY-MM-DD`, which it works through in UTC, or an RFC 3339 time, whose offset
  is turned into UTC), and `PATCH /api/keys/{id}` sets it or, with null or an empty string, clears it; a time
  that has passed is refused, because a key is stopped now by turning it off, and so is one in the year 10000
  or later, which would be stored with a sign and read as long passed: a key meant never to expire is given no
  expiry. A change refused for any of its fields changes the expiry no more than the rest. A key past its
  expiry is refused at the gateway with 403 `key_expired`; a request already running when it passes, a stream
  included, runs to its end. The page shows an expiry given as a date as the day it works through. Rotating a
  key (`POST /api/keys/{id}/rotate`, with an empty JSON object as its body, so a plain form on another page of
  the same site cannot rotate it) gives it a new secret and keeps everything else — its id, name, limits,
  binding, recorded usage and its place in the per-minute limit — and the old secret is refused for every
  request after it; one already running on it runs to its end. The key itself is shown to its owner alone:
  another account's key reaches an admin as a hint (`key_hint`), the fixed `dreamgate_` prefix with the first
  four and the last four of its random characters, enough to tell it apart and to match one someone reports,
  and an admin who rotates another account's key is not given the new one, which the owner reads from their
  own list.
- **Connections** — add and health-check upstreams. A connection that no check has reached yet reads "not
  checked yet" rather than down, here and in the gate readout on the Overview, because the gateway only puts
  one whose check failed behind the others. Beside its health is how many models its last list named, with the
  names on hover, or "models unknown" when no list has been read. Below the connection table, **Models by
  connection** lists each model in the last readable list with the connection that listed it; a model listed by
  several connections has a row for each, and a connection whose list is unknown is not shown as an empty list.
  Each row also has the model's context window, output limit and reasoning levels, "unknown" where nobody gave
  one, and **Edit** sets them by hand: a value set there says so, with what the engine says beside it when it says
  anything, and emptying a field goes back to the detected one. **Disable** takes the model out of the model
  list, and its row reads dimmer until it is enabled again; **Make private** keeps it to admins, and its row says
  so; **Manage access**, on a private model's row, opens the accounts with a search by name and a checkbox each,
  where **Select all** picks the ones the search shows, and the row then says how many have it. A model with
  anything set that no connection lists any more keeps a row, so it can be cleared. The page reads this from
  `GET /api/models`, which is admin-only like the rest of the page.
  The round reads those lists every 30 seconds, and **Refresh model lists** asks for that read now instead of
  waiting for the next round, saying what each
  check read: how many models its list named, that the connection is down, or that it answered and no list
  could be read from what it said. Only an admin can ask for it, and only the connections that are turned on
  are read, because the model list is merged from those alone. A column shows each connection's last 24 hours,
  from `/api/stats/connections`, read when the view is opened rather than with every page, because it reads a
  day of rows; a read that fails says so in the column and leaves the rest of the page as it is. The
  column shows the requests the connection answered and how many of those answers were errors; how often it
  failed a request it was sent — it could not be reached or gave no answer, its answer broke off, or its
  stream went quiet for the stall window — and how many of those requests were passed on to another
  connection, which is a failover; and the median and 95th percentile of how long its answers took, single
  answers and streams apart, because a stream's time is its whole length. An answer that was an error is left
  out of the times, so a refusal that comes back at once cannot make a connection look fast, and a time
  nothing measured is left out rather than shown as zero. A stream that broke off or went quiet after its head
  was sent is counted as a failure and not as an answer, and its time is left out too, because a stall would
  put the whole stall window into it; a stream its client left, or one the gateway cut short while stopping,
  keeps its row and its time. The failures are kept with the request while it runs and written together when
  it ends, so going on to the next connection never waits for a write, and a failure that cannot be written is
  logged and changes nothing for the request; a failure of a connection removed while the request ran is left
  out, and the request's others are kept. They go to a table of their own, because a usage row only says which
  connection answered; they go with a connection when it is removed, and the health round removes those older
  than the day, because nothing reads them after it. A few things are counted as they are: a failure of the
  model list counts against its connection and is never passed on, while a model list that was answered is not
  counted as an answer; a single answer the gateway cut short while stopping is recorded as a 503 against the
  connection that was working on it, so it shows among that connection's errors although the connection did
  not fail; and a failure just before the gateway cut a request while stopping counts as passed on, because
  the request had already gone on. Admin-only, like the per-account figures, and that rule is on the routes as
  well as on the page. The key a connection carries is returned to an admin alone, and so is its address;
  every signed-in account still sees the connection itself — its name, health, priority, default model and the
  ids its last list named, without the private ones, here or as the default, for an account that is not an admin
  — because the gate readout
  and the model list need it, and its type, which names the
  kind of service and nothing about where it is; a key holder reads the ids of the connections that are turned
  on from `/v1/models` as well. The table names a connection's type when it is OpenCode Go or Mistral; picking
  OpenCode Go in the form fills in its address when the field is empty, and a Mistral connection's address is
  left for the admin to type, because a Mistral deployment can sit anywhere.
- **Connect a client** — the base URL, a key picker, a model picker and a copyable curl request that already
  carries the model picked. The models are the list `GET /v1/models` gives that key, read when the view is opened
  and again for each key picked, and the menu starts on the key's pin, else the default of the connection tried
  first when the list names it, else the first model in the list; a request that fails over is sent with the
  default of the connection it reaches, so that start is not a promise. A pinned model is offered even when no
  list names it or the list could not be read, and the view says that chat is sent with it whichever model is
  picked. When the list could not be read or is empty and the key pins nothing, the menu says there is no model
  available, gives the reason, and the request keeps `<model>` for the client to fill in; a list that failed is
  read again when the view is opened again.
- **Sandbox** — chat with any model a connection serves, through the same gateway the clients use, so the request
  is recorded like any other. Pick a key and a model from the gateway's model list; the answer streams in as it
  arrives and the conversation stays in this page until it is cleared or the account signs out. A model that
  sends reasoning gets it as a separate section above the answer. **Stop** ends an answer that is still arriving
  by closing its request, and the engine stops with it; clearing the chat and signing out do the same. The text
  that had arrived stays, marked as stopped, and goes along with the next message. An answer stopped before any
  text is not sent along, and neither is its question.
- **Accounts** — per-account totals split into input and output tokens, beside what the account used
  today in output tokens, which is what the daily limit counts, and everything an admin
  can do to an account: the daily token limit, a new username, a new password, a new setup code, disable,
  delete, approve an account that is waiting. Each account says whether it has a password yet and until when
  a setup code given to it works. Admin-only. This is also where an admin opens or closes self-registration,
  turns approval on or off, and makes an account without opening registration; the setup code for it, and for
  every new one, is shown once in a dialog with a copy button.

Every token figure on the page says which side of a request it counts: input tokens, what was sent in; output
tokens, what the model generated; or the two together, where a figure is measured against a limit or a chart
has always counted both. A key's token cap and its daily and monthly limits say that they count both, and so
does the message a request is refused with when it reaches any of them; an account's daily limit counts the
output alone, and its refusal message says so. The
tables and the live traffic feed show the two sides as separate columns rather than one sum, and `/api/keys`,
`/api/keys/others` and the per-account and per-model rows of `/api/stats/summary` carry `prompt_tokens` and
`completion_tokens` beside the total they already had. A key in `/api/keys` and `/api/keys/others` also
carries its `daily_token_cap` and `monthly_token_cap`, and what it has used of each, `used_today` and
`used_this_month`, input and output together.

A recorded row whose counts the gateway estimated, because the upstream reported none, is marked the way a
stream's estimate is: its input and its output tokens each carry a ~ in the Activity table, the live traffic
feed and the gate readout on the Overview, and say on hover that the upstream did not report them. The row has
one flag for both counts, `estimated`, and `/api/stats/recent` and the row's event on `/api/live` carry it
beside them. The token totals add estimated and reported rows together and do not say how much of a total is
estimated.

The dashboard reads `/api/stats/summary` and subscribes to `/api/live`, so the counters, the charts, the
presence panel, the activity table and an account's row in the Accounts view update as traffic arrives — rows
land in the current view without a reload. The only thing the page asks for on a timer is the presence panel,
every 30 seconds, because the five-minute online window passes with time as well as with traffic.

A stream is on the page while it runs, not only once its row is written. The gateway keeps how far each
stream in flight has got — the input and what it has generated so far, each by the same estimate a row is
given when nothing is reported until the upstream has reported that count itself — and
`/api/live` sends that to a page at most four times a second, and only when what that page would be sent has
changed, however many streams are running. The two generated figures at the top of the Overview include it,
and their notes say how much of the figure is still being generated, marked with a ~ while it is the gateway's
estimate, and the recorded row stays one when the upstream never reports the count; the live traffic feed shows
each stream as a row marked live, above the recorded rows and within the same twelve, its input and its output
tokens each marked with a ~ while that count is the gateway's estimate, because an upstream can report the input
before what it generated. The other figures, the charts and the support panel move when the row is recorded.

When the request finishes, the stream leaves the list in the same step that sends its row, so a page goes
from one to the other in one repaint: the figure neither dips while the row is written nor counts the two
together, and it settles on what was recorded, which can sit below the estimate. Every stream's share of what
is being generated goes to anyone signed in, because the platform total adds it up; the streams themselves,
with their key and model, are listed for an admin and otherwise only the caller's own, like the rest of the
usage. A member is sent another account's row as its token figures alone, with the stream it settles and
when it was recorded, and without its key, account, model or id, so the platform total a member sees moves
with every account's traffic and settles on what was recorded. Progress repaints the Overview's figures and
feed alone, so a menu or a field being typed in elsewhere is not rebuilt under the person using it.

The platform total is the only figure that
counts other accounts, and it is shown to anyone signed in; the other figures and the charts on the
Overview are this account's own. The live traffic feed, and the gate readout that follows its newest
row, carry every account's requests for an admin and this account's for anyone else, and the feed's
heading says which. Per-key figures are always shown; the accounts table is admin-only.

Presence is measured in the process, not stored: an account is online while a request of theirs
came through the gateway in the last five minutes, and generating while one is in flight. The
panel is empty until there is traffic and clears when the gateway restarts, which is why it is a
live reading rather than a figure in the database. Names in that panel are shown to an admin
only, like the rest of the per-account data.

Self-registration is closed by default as soon as the first account exists, because the first account
to register is the admin. An admin can open it again from the Accounts view. The entry screen opens on
Sign in for an instance that already has accounts, and on Register for a first account, because there
is nothing there to sign in to; Register is offered only while registration is open, and while it is
closed `POST /api/register` answers 403, so an admin either opens registration or makes the account
themselves from the Accounts view.

An account an admin makes has no password. Making it answers with a one-time setup code, shown to the
admin once, in groups of four (`1a2b-3c4d-…`), which works for seven days: the person signs in with the
username, the code and the password they choose — `POST /api/login` with `setup_code` beside `username`
and `password` — and from then on that password is checked. Without the code nobody can set the
password, so a username that is guessed cannot be claimed; a sign-in without one is answered as a wrong
password, so the answer does not say which accounts are waiting for a code. A code is typed in any case,
with or without its dashes. It is used once: two sign-ins with the same code at the same moment let one
in, and the other is answered as the used code it has become. An admin gives any account a new code from
the Accounts view (`POST /api/users/{id}/setup-code`), which replaces the one before it. For an account
that has a password it is a reset that the person carries out, so the admin never learns the new
password: the old one keeps working until the code is used, and using it signs out every session the
account had. A password an admin sets directly cancels a code given before it. A wrong code, an expired
one, and a code for a username nobody has get one answer; a password under eight characters given with a
code is refused before the account is read. Only the code's bcrypt hash and the time it stops working
are stored, so a copy of the database does not hand out the accounts waiting for one, and the Accounts
view shows until when a code works, never the code. An account made before setup codes existed that
never got a password has no code either, so nobody can sign in with it until an admin gives it one; the
Accounts view marks it.

New accounts are held for approval, on by default: `POST /api/register` answers 200 with
`pending: true` and no session, and signing in answers 403 until an admin approves the account in
the Accounts view. The setting is `require_approval` in the `settings` table and can be turned off
there; the first account is never held, because there is no one to approve it, and an account an
admin made is not held either, because that admin approved it by making it.

An account is identified by its username, and the only fields are the username, the password,
the role, the daily limit, whether it is enabled, whether it is waiting for approval, and a setup
code given to it, stored as its hash with the time it stops working. A code belongs to the account
rather than to its name, so after a rename it is used with the new name.
Disabling an account signs it out, refuses its keys at the gateway with 403, and stops a new
sign-in; deleting it takes the account, its keys, its sessions and everything recorded for it,
because those reference it with `ON DELETE CASCADE`. An admin cannot delete the account they are
signed in with. Changing one field changes only that field, so setting a password does not clear a
limit. A password an admin sets cancels a setup code given before it and signs the account out, as a
reset with a code does, because a password is set for someone most often when the old one is lost or
known to someone else; an admin who sets their own password is signed out everywhere but the session
they set it from, so that page stays signed in.

It follows the system theme with a manual light/dark toggle next to Sign out, the sidebar collapses
to an icon rail and becomes a drawer under 768px, and deleting a key, an account or a connection
asks for confirmation first. There is no connection-status chip in the header: the live stream
reconnects on its own, and a request that arrives moves the counters.

## Security

What an unauthenticated request can reach is the entry screen: `POST /api/register`, `POST /api/login`,
`GET /api/settings`, the static files, and `GET /health`, which says only whether the database answers and
whether the pool is in use.
`GET /metrics` needs the token in `DREAMGATE_METRICS_TOKEN` and is not there without one. Everything else needs
a session or a DreamGate key.

- The session is an `HttpOnly; SameSite=Lax` cookie, and it is marked `Secure` when the request
  arrived over TLS, including through a proxy that sets `x-forwarded-proto`. DreamGate does not
  terminate TLS itself, so that is where a production instance should: over plain HTTP a password and
  a session token travel in the clear, which is what the `0.0.0.0` default means on a shared network.
- A session row is refused after the window the cookie lasts (30 days), so a token taken from a shared
  browser and replayed does not work forever.
- Sign-in attempts are bounded to 10 per account per minute, a code given with a sign-in counting like a
  password, and an unknown username answers exactly as a wrong password does, so an attempt cannot be
  used to list the accounts. It takes as long as one too: every refusal costs one bcrypt check, against
  a hash nothing matches where there is nothing else to check — no account, no password yet, no code
  given — so the time an answer takes does not say which usernames exist or which accounts are waiting
  for a code. An account that is waiting for approval or disabled is told so before its password is
  checked, which does say that it exists. Registering does say when a
  username is taken, because the person has to pick another, so while self-registration is open a name
  can be tried there; a name that is free becomes an account, held for approval by default. While
  registration is closed the answer is 403 before the name is checked against the accounts. A state-changing request
  from another site carries no session cookie, so a cross-site form cannot act as the signed-in account.
- Adding, removing or checking a connection is an admin action in the API as well as in the page, and
  the key a connection carries and its address are returned to an admin alone, because an address names an
  internal host and port and can carry a credential of its own. A disabled account is refused at every
  gateway endpoint, not only at the completion path.
- A key is shown to its owner alone, in the answers of the API and on the page. An admin manages every
  account's keys, and sees another account's key by a hint, the fixed prefix with the first four and the last
  four of its random characters, because a key is a credential that bills the account it belongs to; rotating
  another account's key does not hand the admin the new one either. This keeps keys off an admin's screen, not
  out of an admin's reach: an admin can set another account's password and sign in as it, and the owner would
  notice only by being signed out and their password no longer working. The keys are still stored as they are,
  so the database itself is as sensitive as before.
- A key, its account and its limits are read from the database on every request, and a read that fails — a
  write holding the database past the busy timeout, a disk that fails — answers 503 `unavailable` with a short
  reference and is logged under it, rather than letting the request through unchecked: a limit that could not
  be read is not a limit that was not reached. Deleting an account deletes its keys, so a key whose account is already gone is
  answered as a key that no longer exists.
- Every statement takes its values as parameters; the only text put into a statement is a scope clause
  that comes from the code. Every value the page prints from the API is escaped on the way into the DOM.
- A name that is taken is named: a username when an account is registered, made or renamed, and a
  connection's name when one is added. A key made or changed with a connection that does not exist is
  answered 400 "no connection with that id". Where a handler answers a failure inside the server, it answers
  `server_error` with a short reference (or, at the gateway, the 503 above), and what the database said is
  written to the log under that reference rather than sent to the client, so a table, a constraint or the
  driver's text does not reach it. Some reads still answer a failure as if they had found nothing — for
  example the connections list as empty, the gateway's own read of the connections as no enabled connection,
  the registration setting as its default, and an account, a key or a connection to act on as not found —
  which is a gap to close rather than a promise. An upstream that fails is named by its connection rather than by its address,
  so an internal host and port, or a credential in a connection's address, does not reach a key holder; the
  whole error, with its causes, is logged as a warning under the connection's name.

One thing is left as it is, and a public release should decide on it first: bcrypt only reads the first 72
bytes of a password.

The moments around a first account are settled. Two sign-ins with the same setup code at the same moment do
not both get in: the password is written only where the code is still the one that was checked, and only while
the account is still enabled and not held, so the one that lands second, or one that lands after an admin
turned the account off, is answered as a code that does not work, and the password that stays is the one whose
sign-in was let in. Whether
registration is open, the role, and whether a new account waits for approval are decided by the statement
that inserts the account rather than by counting the accounts first, so registrations at the same moment on
an empty instance make one admin, and the others are answered as registration being closed.

## Tests

```sh
cargo test
```

The suite runs the gateway against a mock OpenAI-compatible upstream and covers usage
recording, estimation when the upstream reports nothing including reasoning text, the `estimated` flag a
recorded row carries in `/api/stats/recent` and in its event on `/api/live`, true for a row the gateway
estimated and false for one the upstream reported, answered at once or streamed, SSE
pass-through, embeddings forwarded and recorded with the input the upstream reported or the gateway's estimate of
it, no output and nothing about streaming added, legacy completions forwarded single and streamed with the
generated text estimated when nothing is reported, a single completion estimated from its prompt, its suffix and
the text it generated, an embedding sent with the model the client names whatever the key's or the connection's
model, an unknown path or method under `/v1`, and `/v1` itself, answered as JSON,
an OpenCode Go connection sent the gateway's user agent and the client's session, or the gateway's own
when the client sent none or a blank one, on a request, a health check and the model list, a plain
connection sent neither, a request that fails over sent the headers of the connection it reaches, either
way and streamed, a type the gateway does not know refused, one a newer version wrote listed as stored
and sent the plain API, a connection written before types reading as a plain one, that a client's
reasoning level reaches a plain upstream unchanged, a strict target sent `system` wherever the client
wrote `developer`, one leading merged system message from system messages split by a user turn,
extension fields stripped for a strict target and kept for a plain one, an assistant tool call sent
empty content with its results in order, the dialect unit tests covering the same hygiene on a plain
connection and the merge of system messages with a non-text part kept and an empty instruction dropped,
a role-enum refusal retried exactly once and a
second one answered with the diff, a validation error that is not about a role not retried, a stream to
a strict target sent no `stream_options` and recorded as estimated, a failover from a strict connection
carrying none of its rewrite to the next connection, that a request naming no model
reaches the upstream without one and is recorded as `unknown`, upstream failover,
a connection marked down being tried after the ones that are not rather than skipped, including when every
connection is marked down, and a connection that is full passing the request on to one marked down,
with a failure there naming the full one beside it, the model list asking a connection that is up before one
marked down, an upstream that fails named by its connection and not by its address at the gateway endpoints,
the round of health checks marking a connection that answers, a check keeping the model list it read, reading a
list in another shape as none and keeping the last list of a connection that does not answer, a request going
first to a connection whose list names its model while one never read keeps its place and a key's own model is
the one matched, a key's own connection never moved, nothing moved when no list names the model, a connection
marked down that lists it going ahead of one that is up and does not, a connection's default and an embedding's
model being the ones matched, a connection's default moving no other connection for a model no list names,
`:latest` matched both ways, a list with an entry without an id read as none and an empty one kept, a list that
breaks off leaving the last one, the model list merging the lists in the order a key reaches them with the dates
a check read, a model only a connection marked down lists left out while one two connections list is kept and
the list left empty when every connection is marked down, the model lists read again on demand with what each
check read and an account that is not an admin refused, a model's context window, output limit and reasoning
levels read from a llama.cpp server, a llama.cpp router that is not asked to load a model, and a Strata with and
without a context in its list, against mocks that answer in the shapes those engines' sources and a running Strata
give, nothing made up where an engine states nothing or a 0, a value set by hand ahead of the detected one until it
is cleared, only an admin setting one and a mistake in it refused, an id sent as a key's pin or a connection's
default described as that model, the values following the list each key is given, an engine that stops answering
keeping its values and not holding the list, a list asked of an engine that hangs given up on, the overrides added
to a database written before them with its stored lists still read, a disabled model left out of the list for
everyone and still answered, a private one used by admins alone — by its name with and without `:latest`, a name
the connection does not list, no name, a pin, a default and a fallback, at each endpoint, with nothing refused
reaching the engine, no failover to it, none opened by a check whose answer is no list, and an account that stops
being an admin losing it — one given to accounts used by them and nobody else, until it is taken away, made
public or the account is deleted, a list passed on from a connection hiding the same models, both set by an admin
alone and added off to a table written before them,
the dashboard's files sent with `no-cache` and its page naming the script and the style by their contents, the
activity history paged by row with each page naming the next, narrowed by key, account, model, outcome and
whole UTC days, a member's history being
its own and another account's refused, a filter that cannot be read refused, the CSV export carrying
every matching row across the pages it is read in with empty cells for what nothing reported, quoting
and a formula written as text at a cell's start, after a `;`, after a line break and after a quote that
opens a part, a page larger than the most read as the most, a limit that cannot be read refused, a value
left empty left out, a connection filter, a key deleted through the API reading as none with its row
kept, a day ending before the first second of the next, a member's export its own rows and another
account's key id giving it none, each connection's figures for the last day — a failure it
passed on and one it could not, a failure before a full connection still passed on, a model list's failure
never passed on, a single answer that broke off passed on and a stream that broke off counted as a failure and
not as an answer, an error answer counted and left out of the times, rows older than the day left out, the
answer and its time on the connection that gave it, a failure that cannot be written leaving the request as it
was, the failures written when the client leaves, a connection removed while the request ran left out without
losing the others, the health round removing failures older than the day, an admin's alone, gone with the
connection when it is removed, and the table and its indexes added to a database written before them — the
model recorded for a streamed request when nothing is pinned to a key or a connection, per-key limits and their
validation, a key's daily and monthly limits refused with their own messages, a row at the first second of the
day or of the month counting toward it and one in the second before not, in the list and at the gateway, a day
or a month limit removed with null, the headers saying what was left with a warning at a fifth, none for a
request with no limit, a limit below one refused on a change, the day and month added to a key written before
them, the holds of a key's day and month counting the requests running, a key's expiry refused when it has
passed or is past the year 9999, refusing the key at the gateway and the model list once it has, set with an
offset and kept in UTC, left as it is when a change leaves it out or is refused for another field, cleared
with null or an empty string and left empty on a key written before it, a key's last use, not moved by a model
list or a refused request, rotation keeping the id and the usage and refusing the old secret, refused without
a JSON body and not found for a key that does not exist, an admin not given another account's new key or its
key in the list, a member rotating their own key and given it, and a member unable to rotate another's, the
per-key, per-account and per-model figures carrying the input and the output apart, including for a key or an
account with no usage and after a key is deleted, the keys list being the caller's own with the other
accounts read by an admin alone, per-account daily token limits including the day
boundary and the admin-only rule for setting one, the admin/user scoping of the stats
queries and the split between a caller's own figures and the platform total, every account listed for an admin
however many there are, including one past the twentieth by name that is waiting for approval, a taken username named when registering, including one held for approval, with any other failure
answered as a server error, the registration setting being read before sign in and closed by default after the
first account, approval being on by default and blocking a sign-in until an admin grants it, an
account made by an admin signed into only with its setup code, the code used once, typed in any case and without
its dashes, and refused with one answer when it is wrong, expired, or given for a username nobody has, a new
code resetting a password that keeps working until it is used, then signing out the account's sessions, a
password the admin sets cancelling a code and signing the account out, the admin's own sessions included but the
one it was set from, a code waiting for a disabled or pending account and working once it is let in, a blank
code read as none, a code with no time refused, code sign-ins counting toward the attempt limit, a code working
for seven days, an account from before codes with no password claimed by nobody until it is given one, the
account races, run against several database connections at once: many registrations at the same moment on an
empty instance making one admin that is not held for approval, and two sign-ins at the same moment with one
setup code letting one in, with the other refused and the stored password the one that was let in, the account
actions (disable,
rename, new password, approve, delete) and what they do to a sign-in, a key and the recorded usage,
that deleting a key leaves the rows recorded for it and the
counters standing, the presence counts while a request is in flight, a stream's progress reaching the live
stream while it runs, moving from the estimate to what the upstream reported, with the input marked as reported
on its own when an upstream reports it first, and leaving it only when its row
arrives, which names the stream it settles, another account's stream listed for an admin and only counted for a
member, who is sent its row's figures and nothing else, the connections routes being
admin-only with the key a connection carries and its address returned to an admin alone, a key made or changed
with a connection that does not exist answered as a mistake in what was sent, a key's connection, model or limit
cleared with a null while a field left out keeps its value, a duplicate connection name named,
with a database that refuses a connection or an account answered as a server error with a reference and none
of the driver's text, the model list refusing a
disabled account the same way the completion path does, a request refused rather than let through when its
key's per-minute count, its cap or its account's day cannot be read, the gateway endpoints refusing a key
whose account cannot be read and answering one whose account is gone as unknown, sign-in attempts being
bounded per account, a
session refused past the window the cookie lasts, the cookie marked Secure only when the request came
over TLS, the migration of a usage table written before the prompt cache and timing columns — the rows
already there keep their values and read as unknown, and a value already reported is carried across the
rebuild of that table — and which fields a recorded row carries when an engine reports a cache hit or
timings against when it reports nothing, including a usage block that reports no token counts and is
therefore estimated, and the migration of a database
written with the old columns (a display name, an email, a
lifetime cap), or with usage rows that were taken with the key, to the current shape, with every index on the
usage table in place after that table is rebuilt, a rebuild that fails partway leaving the table as it was and
foreign keys on, and a rebuild left half-done by an earlier start run again with the rows keeping their values,
the health check reading the database and answering 503 when it cannot, `busy` when the pool is in use and 503
once it has been in use for longer than a query waits, `/metrics` not being there without a token or with a
blank one, reading a token without the line break around it and refusing a scrape without it, the counts a
scrape reads after traffic — answers by route, status and type, refusals included, tokens reported and estimated
apart, a stream's row counted as well as a single answer's, a connection that failed before answering, histogram
buckets that are cumulative, a usage row that could not be written by a single answer or by a stream, a stream
in flight on the gateway and on its connection, and which connections are up — and, in a test binary of its own
so its subscriber is the global one, the access log writing one line per request, a failure as much as a
success, with neither its headers nor its query. The stall test in `tests/concurrency.rs` checks the stall count
as well, and that the stall is written down against its connection, naming the stream's row. A health check whose
database does not answer within the second is not tested, because a database that hangs cannot be held still in
a test.

The concurrency tests (`tests/concurrency.rs`) run the gateway against a mock upstream that counts how many
requests it is working on at once, and check that requests are answered at the same time rather than one after
another: ten, fifty and a hundred at once, twenty streams at once, a slow connection not holding requests that
go elsewhere, a connection at its limit answering at once instead of queueing and giving its slot back to the
next batch, a connection admitted by the capability it states rather than by the default, the gateway as a whole
answering 503 when it is full, a stream holding its slot until it ends, and a client that leaves mid-stream,
while chunks arrive and while the engine is quiet.
The key and account limits are tested at once in the same way: twenty requests sent together on a key limited
to two a minute admit two and refuse eighteen, and after a restart a row from the minute before leaves room for
one; a key cap of one token admits one of ten sent together because the first one's input is held while it
runs, while an account's daily limit of one token counts recorded output only, so ten sent together are all
admitted while they run and the next is refused once their rows are written; a request turned away at a full
connection gives back its place in the minute, so
the key can still send the one it has left, while one whose client left after it reached a connection keeps
it, as does one whose row could not be written; thirty requests a millisecond apart on a key limited to thirty
a minute are all admitted while the earlier ones are being recorded; and a disabled account at a limit is
answered as disabled. Unit tests beside `src/reservations.rs` check the
holds directly: a recorded request counted only by readings that did not reach its row, rows read too long ago
not decided on, a key with no limit holding nothing, and an account's daily limit counting only what the rows
said.
The time bounds are tested the same way: a stream that runs past the request deadline without ever going quiet
has to arrive whole, including its usage chunk, so the row is not an estimate; a single answer is still given its
deadline; a stream that goes quiet for the stall window is closed, its row recorded as an estimate, and its slot
given back; a stream that goes quiet for less than the window and then continues is not closed, because the
window bounds silence and restarts after each read; a connection that never answers at all is given up on within
the window; and the model list, which is not a stream, is given up on by the same deadline when that is under
the 4 seconds it has. Each request carries its own marker and the mock answers with that marker, so the tests can
tell which response and which usage row belong to which request and that no row is a mix of two, and the tests
that check a limit assert that the rows are the requests that were admitted and no more. Where timing is asserted
it is asserted as an ordering, or as a wall clock well under what the same requests would take one after another,
rather than as a particular request taking a particular number of milliseconds, because a shared runner can be
slow, and the time-bound tests keep an order of magnitude between a delay and the window it is testing. A test
that is about a time bound names its own — a stall cannot be measured in two minutes — but the client it builds
is the client the gateway builds, through `limits::http_client()`, so what a test measures is the configuration
the gateway runs with rather than one the test invented: if the total deadline came back, the long stream test
fails at the point where the answer is cut. The stated capability, its validation and the column being added to a
database written before it are tested in the same way the key limits and the other migrations are.

The numbers are not part of the normal run: they measure, so they are only read when asked for, with
`cargo test --release -- --ignored --nocapture`, and the runtime there is the multi-thread one because a
single-threaded runtime would measure one worker rather than the gateway. There is no Go-style race detector in
Rust, so what stands in its place is that shared state is only reachable through types the compiler requires to
be `Send` and `Sync`, plus running the concurrency tests repeatedly. The environment variables themselves are
read in `src/main.rs`, the composition root. The tests in `tests/process.rs` (on Unix) reach it. One starts the
built binary with its address, database and grace window set through the environment, opens a stream through it,
sends the process SIGTERM in the middle of the stream, and checks that the stream arrives whole, that a new
connection meanwhile is answered 503 `draining` at `/health` and 503 `shutting_down` at the gateway rather than
refused, that the process stops on its own with a success even though the client keeps its connection open, and
that the row is in the database file afterwards with no write-ahead log left beside it. Another sends the
process three signals with nothing in flight and a request holding it open whose handler is waiting for a body
that never comes, sent only once the server has answered it 100 Continue, and checks that the second does not
stop it and the third does, with exit status 1. A unit test in `src/shutdown.rs` sends the process itself a
SIGTERM, a SIGINT and another SIGTERM, each after the one before was taken in, and checks that none is lost.
That the listeners are made before the listening line is printed is not tested, because a signal cannot be made
to arrive in the moment between the two without holding the process there, which only a hook in it could do. The
stopping phases are also
tested in `tests/concurrency.rs`: a request that arrives while stopping is turned away with 503 and not
recorded, and so is one that passed the first check and waited on the database while the drain ended; the model
list and the health check say so; a stream in flight is let finish with the drain ending only once its row is
written, and while the drain waits what is in flight reads as that stream alone; a stream and a single answer
still running when the window passes are ended and recorded, and so is a stream whose client stopped reading. A
dashboard's live stream ending as the stop begins is tested in `tests/gateway.rs`. The others in
`tests/process.rs` run `dreamgate backup` against a database that is open with its latest row still in the
write-ahead log, and check that the copy has the row and is readable by its owner alone, that a second backup to
the same file fails, and so does one to an empty file that is already there, which stays empty, that a backup of
a database that is not there fails without creating it, and that one of a file that is not a database fails and
leaves neither the copy nor its journal behind; and that an argument the binary does not know exits with 2 and
the usage, within a deadline and away from the default port. Both kinds of event stream are checked, in
`tests/gateway.rs`, for the header that keeps nginx from buffering them. The pool size is still not exercised by
a test; the other things tested in `src/main.rs` are the dashboard address the startup line names and the log
filter chosen from `RUST_LOG`, set or not, each a unit test beside the function that picks it. The two time
bounds are exercised, because the tests build the client and the state through the same functions the gateway
uses; the connect timeout and the number of connections kept idle are read through that builder but no test
asserts what they do. The pool and the busy timeout are exercised through `db::connect` against a shared-cache
in-memory database, which is not the same mechanism as writer contention on a file.
