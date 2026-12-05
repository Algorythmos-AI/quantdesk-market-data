# quantdesk-market-data

The market-data service of QuantDesk, a live-money trading platform on Alpaca. It is the **only holder of the data
credentials** and of the login's **one SIP and one OPRA stream**. Engines and the execution gateway never talk to a
data host: they ask this service.

It serves quotes (stocks on SIP, options on OPRA), halt and LULD state, bars with corporate-action adjustment, the
broker's session calendar, its entitlement, its request budget and its health, over an internal HTTP API
([docs/api.md](docs/api.md)). It records every raw stream event to a gzip JSONL tape and archives it write-once to R2.

## What it enforces

- **Feeds.** SIP for stocks, OPRA for options, always named. `PAUSED_FEEDS = ("iex", "indicative")` raises before any
  request, for stocks and options, with no fallback (#718, #720). A data request that names no feed is refused.
- **One connection each.** One SIP stream client and one OPRA stream client. A 406 (connection limit) pages, closes,
  and backs off for minutes; a second connection is never opened.
- **Entitlement.** At startup (and at 06:30 New York by job) SIP and OPRA must each answer 200 over REST. Otherwise the
  service pages and answers every data route 503, and opens no stream.
- **Budget.** A token bucket at 1,000 calls a minute (configurable). Any 429 halves it, pages, and is not retried;
  nothing raises it again except the owner's configuration.
- **Quality.** Stale (stocks 2 s, options 5 s), future-dated (#725), crossed, locked, one-sided, bad tick by SIP
  condition code, and gaps. A failing check means no entries.
- **Halts.** Three-valued (`halted`, `trading`, `unknown`) from the `statuses` and `lulds` channels; silence is never
  "not halted". Market-wide circuit breakers are flagged.
- **Calendar.** Validated through core's `Calendar`; no weekday fallback. The broker's calendar route is on the trading host, which this service cannot reach, so it has no calendar source until the owner names one (docs/alpaca-facts.md, "Open").
- **Credentials** come only from `/run/secrets/qd_data_key_id` and `/run/secrets/qd_data_secret_key`.

## What it never does

It never places, previews or cancels an order, never reads an account, holds no trading key, never opens a stream from
a job, never falls back to another feed, never guesses a session, never prints a secret, and never carries a symbol,
price or account number in a page.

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
| `p2-report --day YYYY-MM-DD` | `make p2-report DAY=...` | prints numbers and codes only (entitlement results, stream uptime per feed, tape parts and sizes, 429 count, heartbeat count) for the P2 session record |

`probe` and `archive` also ping `qd-market-data-probe` and `qd-market-data-archive` with their exit code (core's
`HealthChecks`, key `qd_hc_ping_key`, proxy `QD_PROXY_URL`); a ping never changes an exit code.

### calendar: degraded

With no validated broker calendar (execution's relay is not deployed yet, or is down) the service does not stop: the
entitlement probes, both streams, the tape, the archive job, the heartbeat and `/entitlement`, `/budget`, `/health`
all run. Every engine-facing data route answers `503 CALENDAR_UNAVAILABLE`. `/health` is `degraded` (the `calendar`
check is `down`, a `recording_window` check says the fixed window is in use). The streams subscribe the symbols in
`QD_MD_P2_SYMBOLS` (default SPY, QQQ, IWM, TSLA, NVDA, AAPL, AMD, AMZN, META, MSFT; `QD_MD_P2_CONTRACTS_PER_ROOT`
near-the-money option contracts each, read from the OPRA chain on the data host). The tape and the report use a
fixed 04:00-20:00 New York window on every date (no weekday guess), and each session folder written meanwhile has
`"calendar": "degraded"` in its manifest. A real calendar ends all of it; there is no fallback calendar.

So no data route serves while the calendar is absent. An intraday `/bars` answer whose gap check could not run (no calendar, or
the bars' day outside it) carries `BARS_GAP_UNCHECKED` and `quality.ok: false`, which only matters between a calendar arriving
and the first full gap check.

Non-secret settings: `QD_MD_DATA_DIR` (`/data`), `QD_MD_PORT` (8081), `QD_MD_BUDGET_PER_MIN` (1000),
`QD_MD_CALENDAR_URL` and `QD_MD_CONTRACTS_URL`, `QD_MD_ASSETS_URL` (unset by default; plain http only for `QD_MD_CALENDAR_INTERNAL_HOSTS`, default `execution`), `QD_MD_TAPE_BUCKET` (name starts `qd-`), `QD_MD_ENTITLEMENT_RECHECK_S` (600), `QD_MD_P2_SYMBOLS`, `QD_MD_P2_CONTRACTS_PER_ROOT` (40), `QD_MD_SELF_URL`.
The health heartbeat (every 60 s to `QD_API_URL/ingest/health`, default `http://api:8000`, key id `QD_API_KEY_ID` default `market-data-1`) and the alert client's `QD_PROXY_URL` are also settings.
Secret files: `qd_publish_key` (heartbeat), `qd_data_key_id`, `qd_data_secret_key` (required); `qd_telegram_bot_token`, `qd_telegram_chat_id` (pages);
`qd_r2_account_id`, `qd_r2_key_id`, `qd_r2_secret_key` (archive job only).

## Deployment

Built by CI (`.github/workflows/ci.yml`) into `ghcr.io/algorythmos-ai/quantdesk-market-data` and deployed by the
owner with `qd-deploy market-data <digest>` (quantdesk-infra). Its egress is the proxy, which lets it reach
`data.alpaca.markets` and `stream.data.alpaca.markets` on 443 and nothing else. Scheduled work is `jobs.yaml`.

Pinned dependencies: quantdesk-core at the commit in `CORE_SHA` (`requirements-core.txt`), and the core contracts
vendored in `contracts/` with `contracts.lock.json`; CI and startup both fail on drift.

## Layout

```
src/quantdesk_market_data/   feeds budget rest streams halts quality state entitlement calendar_source
                             corpactions tape archive r2 window ledger p2 p2_report pings service api settings logs __main__
contracts/                   vendored from quantdesk-core, hash-locked
docs/                        api.md  alpaca-facts.md
tests/                       unit tests, recorded stream fixtures, test doubles (tests/ only)
```

See [docs/alpaca-facts.md](docs/alpaca-facts.md) for what was verified against Alpaca's documentation and what is
still open.
