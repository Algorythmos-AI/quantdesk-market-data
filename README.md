# quantdesk-market-data

The market-data service of QuantDesk, a live-money trading platform on Alpaca. It is the **only holder of the data
credentials** and of the login's **one SIP and one OPRA stream**. Engines and the execution gateway never talk to a
data host: they ask this service.

It serves quotes (stocks on SIP, options on OPRA), halt and LULD state, bars with corporate-action adjustment, the
broker's session calendar, its entitlement, its request budget and its health, over an internal HTTP API
([docs/api.md](docs/api.md)). It records every raw stream event to a gzip JSONL tape and archives it write-once to R2.

## What it enforces

- **Feeds.** SIP for stocks, OPRA for options, always named. `PAUSED_FEEDS = ("iex", "indicative")` raises before any
  request, for stocks and options, with no fallback (lab rules carried from trading-lab-research). A data request
  that names no feed is refused.
- **One connection each.** One SIP stream client and one OPRA stream client. A 406 (connection limit) pages, closes,
  and backs off for minutes; a second connection is never opened.
- **Entitlement.** At startup (and at 06:30 New York by job) SIP and OPRA must each answer 200 over REST. Otherwise the
  service pages and answers every data route 503, and opens no stream.
- **Budget.** A token bucket at 1,000 calls a minute (configurable). Any 429 halves it, pages, and is not retried;
  nothing raises it again except the owner's configuration.
- **Quality.** Stale (stocks 2 s, options 5 s), future-dated, crossed, locked, one-sided, bad tick by SIP
  condition code, and gaps. A failing check means no entries.
- **Halts.** Three-valued (`halted`, `trading`, `unknown`) from the `statuses` and `lulds` channels; silence is never
  "not halted". Market-wide circuit breakers are flagged.
- **Calendar.** Validated through core's `Calendar`; no weekday fallback. The broker's calendar route is on the trading host, which this service cannot reach, so it has no calendar source until the owner names one (docs/alpaca-facts.md, "Open").
- **Credentials** come only from secret files under `/run/secrets/` (listed below). The only broker credential is
  `qd_data_key_id` and `qd_data_secret_key`, a paper-account key pair used for data only: the trading host is
  unreachable by egress and refused in code (`rest.py` accepts no REST base but `https://data.alpaca.markets`).

## What it never does

It never places, previews or cancels an order, never reads an account, never reaches the trading host (its one broker
key pair is used for data only), never opens a stream from a job, never falls back to another feed, never guesses a
session, never prints a secret, and never carries a symbol, price or account number in a page.

## Run

```
make bootstrap     # hash-locked deps into ../.venv, then quantdesk-core at CORE_SHA (the sibling clone must be at it)
make ci            # ruff, mypy --strict, pytest (network blocked), contract hash, no test doubles, jobs.yaml
```

The container (`python -m quantdesk_market_data <command>`):

| Command | Used by | What it does |
|---|---|---|
| `serve` (default) | the `market-data` compose service | streams, REST, HTTP API on 8081, tape |
| `probe` | job `entitlement-probe`, 06:30 New York | REST probe of SIP and OPRA; pages and exits 1 on failure; never opens a stream |
| `archive` | job `tape-archive`, 17:00 New York | seals closed tape sessions, uploads them write-once to R2, verifies |
| `healthcheck` | the image `HEALTHCHECK` | `GET /health` on loopback |
| `live` | job `liveness-ping`, every 5 min 04:00-20:00 New York | `GET /health` on the service (`QD_MD_SELF_URL`, default `http://market-data:8081`); 200 (ok or degraded) pings `qd-market-data-live`, anything else pings `/fail` |
| `p2-report --day YYYY-MM-DD` | `make p2-report DAY=...` | prints numbers and codes only (entitlement results, stream uptime per feed, tape parts and sizes, 429 count, heartbeat count, event-loop lag, tape writer backpressure) for the P2 session record |
| `prune` / `prune --delete` | job `tape-prune` (`prune --delete`), 22:30 New York, Mon-Fri; `make tape-prune` lists by hand | lists, or with `--delete` removes from local disk, the tape sessions older than `QD_MD_TAPE_RETENTION_DAYS` (default 7) whose every file is accounted for by a verified upload receipt and confirmed in the bucket; see "Tape prune" |

`probe` and `archive` also ping `qd-market-data-probe` and `qd-market-data-archive` with their exit code (core's
`HealthChecks`, key `qd_hc_ping_key`, proxy `QD_PROXY_URL`); a ping never changes an exit code. An archive run the
tape lock refuses pages (`md-archive-locked`, priority 4, the priority of a failed upload); the next run that goes
ahead resolves it.

Pages and the shared alerts root. The service and every job page through core's `Alerts` on one root,
`/data/alerts`, each under an owner role (core 0.3.1): the service as `md-service`, every job (`probe`, `archive`,
`prune --delete`) as `md-jobs`. A priority-5 page that no channel sends within 60 s is a lost page; the process that
raised it claims its 60 s marker first, so the service's own lost page closes its entitlement gate (`PAGE_LOST`, 10
minutes). Any other process claims that marker only 120 s after the page was raised, and leaves a tombstone so the
raising process still learns of it. A process on the root without an owner would claim every marker at 60 s, as
core 0.3.0 did, so every process that builds an `Alerts` here must pass a role (a test scans for it). A job closes its
pager before it exits (at most 15 s to deliver what it still holds); a priority-5 page it lost, or still holds unsent
at that point, turns an exit 0 into 1, so the host's `OnFailure` alert pages the owner, and logs `job page lost` with
code `JOB_PAGE_LOST` and no page text. A job that already failed (1) or was refused (2) keeps its code.

The archive sends a session's parts 16 at a time (`QD_MD_ARCHIVE_WORKERS`, 1 to 32), holding at most 128 MiB of them
at once, over the R2 client's kept-alive connections. Each part costs the client well under a millisecond; the rest
is the round trip to the bucket, so the parts in flight set the rate. Every part stays a conditional create, a resumed
session is still asked for by HEAD, and the manifest goes only once every part is confirmed, the receipt after it. A
429 is shared: every part waits out its hold (the Retry-After, capped, plus jitter), one part at a time tries while the
storm lasts, and after `TRIES` such tries the session fails `status_429`, so a storm costs about one part's tries. The
`archive` log line says what the run moved: `workers`, `uploaded` (parts sent now), `sent_bytes`, `retries`, `seconds`.

### Tape prune

The recorder and the archive job never delete anything. `prune` is the only thing that removes tape from local disk.
The `tape-prune` job runs `prune --delete` at 22:30 New York on weekdays: after the 17:00 archive (whose timeout
ends it by 17:30), outside the 04:00-20:00 recording window, and after the evening `p2-report` run by hand (40 minutes
or more), which uses the same `job` service and its one fixed address on the host. Without `--delete` it only lists (no lock, no write,
no secret, no request to the bucket).

A session folder is deleted only when all of this holds; otherwise the whole session is kept:

- **Retention.** Its 17:00 New York close is strictly more than `QD_MD_TAPE_RETENTION_DAYS` days ago. Not set,
  the variable is 7 (about five sessions on disk; the disk fills in about ten). A value that is set, an empty one
  included, must be plain digits from 1 to 3650 (no sign, padding or leading zero): otherwise the command exits 2
  (`TAPE_RETENTION_INVALID`) and looks at nothing; it never falls back to the default. It also exits 2 without
  `QD_MD_TAPE_BUCKET` (`TAPE_BUCKET_UNSET`).
- **Not in use.** It is a real folder (a link or a file with a date for a name is never entered and never counts as
  a session); it is sealed; it is not the current session, the newest session folder or the newest sealed one; the
  session folder after it is sealed, so the next seal always finds the manifest it chains to; it holds no `*.tmp`.
- **Receipt.** `receipts/<session>.json` is a verified receipt for the configured bucket, and for every part and the
  manifest it holds an object whose key is exactly `tape/<session>/<file>`, whose `bytes` equals the file's size and
  whose `sha256` equals the file's sha256, both read again at prune time. The manifest must list exactly those parts.
  `calendar-degraded.json` is never uploaded; it is deleted only when the receipted manifest records the same
  `calendar` and `window`. Any other file, a symlink or a folder inside the session keeps it.

- **The bucket.** With `--delete`, after the local checks pass and before anything is moved or unlinked, the bucket
  is asked (a HEAD, with the archive's R2 credentials, up to 32 in flight at once) for every file about to be
  deleted: the object at
  `tape/<session>/<file>` must exist (`PRUNE_REMOTE_MISSING`) with the receipt's size
  (`PRUNE_REMOTE_SIZE_MISMATCH`), and when its ETag is an md5 (one PUT, as the archive writes), the local file's md5
  (`PRUNE_REMOTE_CHECKSUM_MISMATCH`). A request that fails or an answer other than 200 or 404 keeps the session
  (`PRUNE_REMOTE_UNREACHABLE`, `PRUNE_REMOTE_UNREADABLE` for an answer without a size). This holds for a session in
  the root and for one an earlier run left under `tape/pruning/`. The check is on unless
  `QD_MD_TAPE_PRUNE_REMOTE_CHECK` is exactly `0`; while it is on, `prune --delete` without the R2 credential files
  exits 2 (`TAPE_PRUNE_REMOTE_UNSET`) and deletes nothing.

`prune --delete` and the archive job each hold `tape/tape.lock` (an exclusive, non-blocking lock) for their whole
run; whichever finds it held exits 2 (`TAPE_LOCKED`) and does nothing. An archive run skipped this way is not
retried: the next scheduled run uploads what it left. The lock file is opened read-only and created with mode 0644
whatever the umask, so a prune run by another user never leaves a file the archive job cannot lock; its owner is
never changed. A lock error that is not a held lock is `TAPE_LOCK_FAILED`; a lock file that cannot be opened is
`TAPE_LOCK_UNAVAILABLE`. On a read-only file system, where no lock file can be created and no prune can run, the
archive job runs without the lock.

A session leaves the tape root in one rename to `tape/pruning/<session>`, is checked against the receipt a second
time there, and is unlinked, the manifest last and only when it is the one file left.
`receipts/<session>.pruned.json` is the record: `pruning` while under way; `pruned` with the file count and bytes
when the folder is gone; `kept` with a reason code when it is whole in the tape root; `partial` with a reason code
when it is held under `tape/pruning/`, where the count and bytes are those of the receipted files already unlinked.

A folder under `tape/pruning/` that is not deleted (it changed on the way, a step failed, the retention was raised)
goes back to the root only when it is complete and receipted, exactly as a session in the root must be. Any other
folder stays there (`PRUNE_HELD`, record `partial`), so the root never holds a session with files missing. A later
`prune --delete` finishes a held folder once it is past the retention and every file left in it is receipted; a
file without a receipt is never deleted, and the folder waits until the owner has dealt with that file by hand.

Every `prune --delete` first makes the `pruning` records say what the disk says, and closes a `partial` record
whose folder is no longer anywhere on local disk: `pruned`, with the counts it had (what the prune unlinked; a
folder removed by hand is not counted) and reason `PRUNE_CLOSED_BY_RECONCILE`. If `tape/pruning/` exists and
cannot be opened or listed, the run exits 2 (`TAPE_PRUNING_UNREADABLE`). A `pruned` record is never overwritten: a
session restored into the root after a prune is kept (`PRUNE_RECORD_SAYS_PRUNED`) and stays unprunable until its
`receipts/<session>.pruned.json` is removed by hand. Receipts, records and `chain-head.json` are kept. One
structured log line per session carries its date, action, file count, bytes, reason codes and, for a failed step,
the errno name. Exit 0: nothing past retention is left unproven; 1: a session past retention could not be proven or
deleted (the line names the code), or a deleting run lost a priority-5 page (see "Pages and the shared alerts
root"); 2: refused. A deleting run is never silent: a refusal pages `md-prune-refused`
with its code, a session past retention kept unproven pages `md-prune-unproven` with the session's date and its code,
and a clean run resolves both (priority 4, as the archive's failures); it also pings `qd-market-data-prune` with its
exit code. A listing by hand neither pages nor pings.

After the first deploy with the bucket check (it has not yet met the real R2), run one deleting pass by hand
(`docker compose -p qd-market-data run --rm job prune --delete`) and read its log before relying on the timer: the
`tape prune` line's `deleted_sessions`, and any session line whose codes include `PRUNE_REMOTE_UNREADABLE` (an
answer without a size), `PRUNE_REMOTE_UNREACHABLE` or `PRUNE_UNREADABLE`. `p2-report` reports a pruned day as `present=no pruned=yes` and a
held one as `present=no partial=yes`, or `present=no held=yes` when nothing was unlinked from it.

### calendar: degraded

With no validated broker calendar (execution's relay is not deployed yet, or is down) the service does not stop: the
entitlement probes, both streams, the tape, the archive job, the heartbeat and `/entitlement`, `/budget`, `/streams`, `/health`
all run. Every engine-facing data route answers `503 CALENDAR_UNAVAILABLE`. `/health` is `degraded` (the `calendar`
check is `down`, a `recording_window` check says the fixed window is in use). The tape and the report use a
fixed 04:00-20:00 New York window on every date (no weekday guess), and each session folder written meanwhile has
`"calendar": "degraded"` in its manifest. A real calendar ends all of it; there is no fallback calendar. With or
without a real calendar, the streams subscribe the symbols in `QD_MD_P2_SYMBOLS` (default SPY, QQQ, IWM, TSLA, NVDA,
AAPL, AMD, AMZN, META, MSFT; `QD_MD_P2_CONTRACTS_PER_ROOT` near-the-money option contracts each, read from the OPRA
chain on the data host, refreshed hourly, every 5 min after a failed root). A refresh releases the contracts it no
longer picks unless an engine has wanted them since, so P2 holds at most that many contracts a root. The tape has P2
traffic when no engine asks for data. The calendar is
fetched every six hours; after a failed fetch it is asked again after 60 s, then 120 s, 240 s and every 300 s until it
answers (the calendar source's own client: no data-host request, no REST budget token).

### calendar: stale or not covered

A calendar once held is kept while its refreshes fail (nothing replaces it), and it keeps serving: quotes and every
data route go on. Its age is reported instead. Older than 24 h (four missed six-hourly refreshes) the `calendar`
check in `/health` is `degraded`, code `CALENDAR_STALE`; when it does not reach today and the next three sessions
(New York dates) it is `down`, code `CALENDAR_NOT_COVERED`. Either way the service is `degraded` at most, never `down`
(HTTP 200), so neither the image HEALTHCHECK nor the `live` job restarts or fails it over a calendar. `/calendar` adds
`age_s` and `quality` (`ok`, `codes`, the last refresh failure included). A source reply whose session rows stop
before today's next three sessions is a failed refresh: the held calendar and its `fetched_at` stay. Pages (codes
only, no symbol, price or host): priority 4 once when it goes stale, and once more if it gets worse (not covered); the
morning page once per New York day at the first check from 09:00 to 16:00 on a session day while it still is,
priority 5 only from 09:00 to 09:30 (a lost priority-5 page closes the entitlement gate, so never mid-session) and
priority 4 after that. A weekend never pages in the morning; an uncovered weekday, or one after the calendar's last
session row, does; a weekday holiday it holds, such as 12-25, does not. Once a refresh succeeds, a recovery goes to
each key fired and to the calendar keys of today and the two days before. What was sent is kept in
`calendar-pages.json` beside the calendar cache, so a restart neither pages again nor forgets what to resolve. With
no calendar held at all these pages are not sent (that is `calendar: degraded` above).

So no data route serves while the calendar is absent. An intraday `/bars` answer whose gap check could not run (no calendar, or
the bars' day outside it) carries `BARS_GAP_UNCHECKED` and `quality.ok: false`, which only matters between a calendar arriving
and the first full gap check.

Non-secret settings: `QD_MD_DATA_DIR` (`/data`), `QD_MD_HOST` (bind address, `0.0.0.0`), `QD_MD_PORT` (8081), `QD_MD_BUDGET_PER_MIN` (1000),
`QD_MD_CALENDAR_URL` and `QD_MD_CONTRACTS_URL`, `QD_MD_ASSETS_URL` (unset by default; plain http only for `QD_MD_CALENDAR_INTERNAL_HOSTS`, default `execution`), `QD_MD_TAPE_BUCKET` (name starts `qd-`), `QD_MD_TAPE_RETENTION_DAYS` (7 when not set; read only by `prune`, which refuses a set value, empty included, that is not plain digits 1 to 3650), `QD_MD_TAPE_PRUNE_REMOTE_CHECK` (on; `0` turns off the prune's HEAD check), `QD_MD_TAPE_ENCODERS` (2, for the 2.5 CPU cap; 1 for 1.5; a whole number 1 to 4, anything else refused at start; a failed encoder process shows as `tape_encoders` degraded, `TAPE_ENCODER_FAILED`, in `/health`), `QD_MD_ENTITLEMENT_RECHECK_S` (600), `QD_MD_P2_SYMBOLS`, `QD_MD_P2_CONTRACTS_PER_ROOT` (40), `QD_MD_SELF_URL`.
The health heartbeat (every 60 s to `QD_API_URL/ingest/health`, default `http://api:8000`, key id `QD_API_KEY_ID` default `market-data-1`) and the alert client's `QD_PROXY_URL` are also settings.
Secret files: `qd_publish_key` (heartbeat), `qd_data_key_id`, `qd_data_secret_key` (required); `qd_telegram_bot_token`, `qd_telegram_chat_id` (pages);
`qd_pushover_app_token`, `qd_pushover_user_key` (pages, optional; without them, or with core's absent marker, pages go to Telegram only);
`qd_hc_ping_key` (healthchecks pings); `qd_r2_account_id`, `qd_r2_key_id`, `qd_r2_secret_key` (archive job only).

## Deployment

Built by CI (`.github/workflows/ci.yml`) into `ghcr.io/algorythmos-ai/quantdesk-market-data` and deployed by the
owner with `qd-deploy market-data <digest>` (quantdesk-infra). Its egress is the proxy, which lets it reach
`data.alpaca.markets`, `stream.data.alpaca.markets`, R2 (the tape), `api.telegram.org`, `api.pushover.net` (when Pushover is configured) and `hc-ping.com`, on 443 only;
the trading host is denied (quantdesk-infra `compose/qd-market-data.yaml`). Inside the host it talks plain http only to
the allow-listed qd-internal services `api` (heartbeat) and `execution` (calendar, clock and contracts relays).
Scheduled work is `jobs.yaml`.

Pinned dependencies: quantdesk-core at the commit in `CORE_SHA` (`requirements-core.txt`), and the core contracts
vendored in `contracts/` with `contracts.lock.json`; CI and startup both fail on drift.

## Status

- Deployed on the host since 2026-12-05 (desk feed).
- Calendar: degraded until a validated broker calendar is served to it (execution's relay; see "calendar: degraded"
  above).
- P2 acceptance ("5 sessions with entitlement verified and no 429s"): pending, 0 of 5. Sessions start Monday
  2026-12-07.

## Branches and releases

`integration` is the default branch: branch from `origin/integration`, open the PR into `integration`, let the `ci`
checks (`test`, `image`) pass, squash-merge. `main` is the release branch: it takes only a release PR from
`integration`, merged by the owner with a merge commit, never squashed. The first release PR (#7, 2026-12-06) was merged
as `22ada03`, and the host has run its image since 2026-12-06 (quantdesk-infra `docs/runbooks/p2-record.md`, step
3e). The host deploys by image digest, so `main` does not change what runs until the owner runs `qd-deploy`;
quantdesk-infra's `qd-deploy-notify` (weekdays 17:15 New York) pages when `main`'s image was built after the one the
host runs.

## Layout

```
src/quantdesk_market_data/   feeds budget rest streams halts quality state entitlement calendar_source
                             corpactions tape archive r2 window ledger p2 p2_report pings service api settings logs __main__
                             relay       read-only relays from execution on qd-internal (option contracts, broker clock)
                             occ         OCC option symbols and the small parsers the quote paths share
                             pages       pages to the owner: a reason code only, no symbol, price or account number
                             calendar_watch  pages a held calendar that is stale or not covered (#46); never stops serving
                             heartbeat   the 60 s health@1 heartbeat to the api, signed with qd_publish_key; ticks on the minute boundary
                             looplag     the event-loop lag monitor (max and p99 on /health headers and in the P2 ledger)
                             models      quotes and trades as the service keeps them, parsed from stream and REST shapes
                             errors      market-data refusals, each a core FailClosedError
                             offload     work kept off the event loop: large JSON bodies, the arrival fsync, file caches
contracts/                   vendored from quantdesk-core, hash-locked
docs/                        api.md  alpaca-facts.md
tests/                       unit tests, recorded stream fixtures, test doubles (tests/ only)
```

See [docs/alpaca-facts.md](docs/alpaca-facts.md) for what was verified against Alpaca's documentation and what is
still open.
