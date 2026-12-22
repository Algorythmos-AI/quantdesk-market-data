# Internal HTTP API

Served by `python -m quantdesk_market_data serve` on port 8081, inside `qd-internal` and `qd-engines` only (nothing
is published on the host). No authentication: reachability is the control. Every response is JSON with
`Cache-Control: no-store`. Times are UTC ISO-8601 with an explicit offset (`+00:00`) except where noted.

## Rules for callers (engines, execution)

1. **Treat anything but `usable: true` as "no new entry".** `usable` is true only when the quote's `quality.ok` is
   true, the symbol's `halt.state` is `trading`, and no market-wide halt is on. It is a refusal flag, never a signal.
2. **Never read "not halted" from silence.** `halt.state` is `halted`, `trading` or `unknown`. `unknown` means the
   service cannot prove the symbol is trading (no coverage yet, a reconnect, or no evidence). Do not enter and do not
   exit into `unknown` or `halted` (plan section 4: nothing exits into a halt; on resumption, collared limits).
3. **A 503 means serve nothing.** (`PAGE_LOST` is one reason: a priority-5 page was lost, so the owner cannot be told; the gate stays closed for 10 minutes after the last loss and reopens only if the probes answer 200.) The service refuses every data route (`/quote`, `/option/quote`, `/bars`, `/snapshots`, `/option/chain`,
   `/halt`, `/news`, `/corporate_actions`, `/assets`, `/option/contracts`, `/calendar`) until SIP and OPRA have both
   answered 200 (`/entitlement`) and a validated broker calendar is loaded (see "calendar: degraded" below). Entitlement lost (a 403 on any
   data-host route except the news and corporate-actions routes, or a stream 409) closes it again at once. A 403 on the
   news or corporate-actions route makes only that route answer `503 DATA_ROUTE_FORBIDDEN_403`; quote, bar and
   snapshot routes go on being served. For 5 minutes after such a 403 the route answers the same 503 without asking
   the data host (no budget token, no further log line); then it is asked again. The owner gets one priority-2 page
   per route class per New York day (resolved by the next 200 on that route), and `/health` carries a `degraded`
   check `route_news` or `route_corporate_actions` until that 200. Execution disarms on lost entitlement.
4. **Quality codes are reasons, not warnings.** Any code in `quality.codes` means "not fit to trade on".
5. **`age_s` is computed by the service at `served_at`**, from the exchange timestamp. Stocks are fit up to 2.0 s,
   options up to 5.0 s; a quote stamped more than 2 s ahead of the host clock is `QUOTE_FUTURE` (#725), never fresh.
6. Do not retry a 503 in a loop. `Retry-After: 30` accompanies an upstream 429.

## Errors

```json
{"error": {"codes": ["ENTITLEMENT_NOT_VERIFIED"], "detail": ""}}
```

| Status | Meaning | Codes you will see |
|---|---|---|
| 400 | an input that is not a symbol, OCC symbol, date, timeframe or adjustment | `BAD_REQUEST` |
| 404 | the feed holds no quote for the contract; an unknown route | `QUOTE_NOT_FOUND` |
| 503 | serve nothing | `ENTITLEMENT_NOT_VERIFIED`, `REST_429` (with `Retry-After`), `BUDGET_EXHAUSTED`, `DATA_AUTH_401`, `DATA_FORBIDDEN_403`, `DATA_ROUTE_FORBIDDEN_403` (`/news` and `/corporate_actions` only), `UPSTREAM_<status>`, `UPSTREAM_TRANSPORT`, `UPSTREAM_SHAPE`, `CALENDAR_UNAVAILABLE`, `CALENDAR_NOT_COVERED`, `CALENDAR_RANGE`, `FEED_PAUSED`, `FEED_NOT_NAMED` |

## `GET /quote/{symbol}`

A stock quote on the SIP feed. The first request for a symbol subscribes it on the SIP stream (quotes and trades); the
answer comes from the stream when it is up and holds a quote, otherwise from REST with `feed=sip`.

```json
{
  "symbol": "AAPL", "feed": "sip", "source": "stream",
  "bid": 10.0, "ask": 10.02, "bid_size": 2, "ask_size": 3, "mid": 10.01,
  "ts": "2026-11-30T15:00:00+00:00", "received_at": "2026-11-30T15:00:00.120000+00:00", "age_s": 0.12,
  "conditions": ["R"],
  "quality": {"ok": true, "codes": []},
  "halt": { "...": "same object as /halt/{symbol}" },
  "usable": true,
  "served_at": "2026-11-30T15:00:00.120000+00:00"
}
```

`source`: `stream` or `rest`. `bid`/`ask` are null when the side is empty (Alpaca's 0). `quality.codes` may hold:
`QUOTE_STALE`, `QUOTE_FUTURE`, `QUOTE_NO_TIME`, `QUOTE_NOT_TWO_SIDED`, `QUOTE_CROSSED`, `QUOTE_LOCKED`,
`QUOTE_NO_SIZE`, `STREAM_GAP` (the quote arrived before the end of a stream outage and may predate missed updates).

## `GET /option/quote/{occ}`

An option quote on the OPRA feed, for a standard OCC symbol (`AAPL261218C00200000`). Same shape as `/quote`, with
`"feed": "opra"`. `halt` is the **underlying's** halt object (an option cannot be traded into its underlying's halt).
Index option roots (SPX, SPXW, NDX, ...) have no stock halt feed behind them, so their `halt.state` is `unknown` and `usable` is always false: they are refused until a halt source exists.
The contract is subscribed on the OPRA stream on first request (at most 950 quote symbols at once; the least recently
asked for are dropped first). `404 QUOTE_NOT_FOUND` when OPRA holds no quote for it.

## `GET /bars?symbol=&timeframe=&start=&end=&adjustment=&asof=`

Stock bars from the SIP feed, all pages.

| Parameter | Values |
|---|---|
| `symbol` | one stock symbol |
| `timeframe` | `1Min`, `5Min`, `15Min`, `30Min`, `1Hour`, `1Day` |
| `start`, `end` | RFC 3339 times or dates, as Alpaca accepts them |
| `adjustment` | `raw`, `split` (default), or `asof` |
| `asof` | `YYYY-MM-DD`; with `adjustment=asof` and `timeframe=1Day`, raw bars are rescaled to that day's share basis (point-in-time, no fake split gap) |

```json
{
  "symbol": "AMD", "timeframe": "1Day", "adjustment": "split", "asof": null, "feed": "sip",
  "bars": [{"t": "2026-11-30T05:00:00Z", "o": 10, "h": 11, "l": 9.5, "c": 10.5, "v": 1000, "n": 10, "vw": 10.2}],
  "quality": {"ok": true, "codes": []},
  "notes": [],
  "served_at": "2026-11-30T15:00:00+00:00"
}
```

`quality.codes`: `SPLIT_SUSPECT` (a daily jump that looks like an unrecorded split, with no volume surge to explain it)
and `BARS_GAP` (intraday: more than five consecutive bars missing inside a session) and `BARS_GAP_UNCHECKED` (intraday: the gap check could not run because no calendar covers the bars; `quality.ok` is false). `notes` explains skipped checks
(`GAP_CHECK_SKIPPED_NO_CALENDAR`). Alpaca writes no bar for a minute with no trade, so single missing bars are normal.

## Routes added for the options clone

Every answer from a SIP or OPRA route carries the header `x-qd-feed: sip` or `x-qd-feed: opra`; the clone refuses an
answer stamped anything else or nothing. Routes that carry neither feed (`/calendar`, `/option/contracts`,
`/corporate_actions`, `/news`) are not stamped. All data goes through the same feed guard, budget and quality path.
Where a shape differs from `quantdesk-options-clone/.../marketdata.py`, it is said below.

- `GET /option/chain/{root}?expiry=YYYY-MM-DD&expiry_gte=&expiry_lte=&strike_min=&strike_max=&type=call|put&page_token=`: the OPRA chain page
  (`/v1beta1/options/snapshots/{root}`, `feed=opra`, limit 1000). Alpaca's own body, untouched
  (`{snapshots: {OCC: {latestQuote, latestTrade, greeks, impliedVolatility, ...}}, next_page_token}`), plus
  `feed` and `quality_failures`: `{OCC: [codes]}` for snapshots whose latest quote fails the quote checks
  (`QUOTE_STALE`, `QUOTE_FUTURE`, `QUOTE_CROSSED`, ...; absent when all pass). One page per call: the caller follows
  `next_page_token` with `page_token=` (the clone does). Alpaca's names `expiration_date`, `expiration_date_gte`,
  `expiration_date_lte`, `strike_price_gte`, `strike_price_lte` are accepted as aliases. `expiry` names one expiry;
  `expiry_gte` and `expiry_lte` name an inclusive range, sent upstream as `expiration_date_gte`/`_lte`. A range names
  both ends, ISO dates, `gte` on or before `lte`, at most 92 days apart (`CHAIN_EXPIRY_SPAN_MAX_DAYS`). One expiry and
  any range bound together, one bound alone, or a bad date is a 400 `BAD_REQUEST`, refused before any upstream request.
  Nothing caches a chain page: every call is its own upstream request.
- `GET /option/contracts/{root}?expiry=&expiry_gte=&expiry_lte=&type=&strike_gte=&strike_lte=&last=`: **execution-served
  relay.** `/v2/options/contracts` is on the trading host, which market-data never reaches. The service reads a relay on
  qd-internal (`QD_MD_CONTRACTS_URL`, `http://execution:8000/option/contracts/{root}` (execution's actual path; `{root}` is filled in
  with the underlying), plain http only for hosts in
  `QD_MD_CALENDAR_INTERNAL_HOSTS`, no credential sent) that must return the body of Alpaca's `/v2/options/contracts`
  for the query `expiration_date_gte/lte`, `type`, `strike_price_gte/lte`, `limit`,
  `page_token`. Answer: `{root, contracts: [...the rows...], open_interest: {OCC: n}, next_page_token: null}`
  (all pages read). `last` keeps only open-interest figures dated on or before it (this is my reading of the clone's
  `last`; confirm it). **Absent relay or a relay failure: 503 `CONTRACTS_UNAVAILABLE`**, nothing guessed.
- `GET /assets?status=active&asset_class=us_equity&exchange=&tradable=`: the listed-stock universe, for Gap Hunter's
  pool builder. **Execution-served relay:** `/v2/assets` is a trading-host route, so the service reads a relay on
  qd-internal (`QD_MD_ASSETS_URL`, e.g. `http://execution:8000/assets`; plain http only for hosts in
  `QD_MD_CALENDAR_INTERNAL_HOSTS`, no credential sent) that returns the body of Alpaca's `/v2/assets` (a JSON list) for
  `status`, `asset_class` and `exchange`. Answer: `{assets: [<Alpaca's rows: symbol, name, exchange, status, tradable,
  class, ...>], count, session_day, cached, as_of}`. `tradable=true|false` is applied here (Alpaca has no such
  filter). The first answer of a New York day is cached under `/data/assets/` and later calls that day are served from
  it (`cached: true`); the previous days' files are removed. No relay (and nothing cached today): 503
  `ASSETS_UNAVAILABLE`, nothing guessed. Defaults: `status=active`, `asset_class=us_equity`. Not feed-stamped.
- `GET /snapshots?symbols=A,B` (up to 200): stock snapshots on SIP, Alpaca's body (`{SYM: snapshot}`).
- `GET /corporate_actions?symbols=&start=&end=&page_token=`: `/v1/corporate-actions` on the data host, Alpaca's body.
- `GET /news?symbols=&start=&end=&limit=&page_token=`: `/v1beta1/news`, Alpaca's body, headlines only
  (`include_content=false`), limit 1 to 50. **internal-only:** headlines are RESTRICTED-class. They go to engines and
  nowhere else: never into a page, a log line, the tape, the console or the api service. This service never logs or
  records a body from this route.
- `GET /bars?symbols=A,B&timeframe=&start=&end=&adjustment=raw|split`: the clone's multi-symbol form,
  `{"bars": {SYM: [...]}, "next_page_token": null, "feed", "adjustment", "quality"}` (every page is read here, so the
  token is always null; `adjustment` defaults to `raw`). The single-symbol form above is unchanged. **Quality is now
  checked per symbol with the single form's rules** (`SPLIT_SUSPECT` for `1Day`; `BARS_GAP` and `BARS_GAP_UNCHECKED`
  for intraday): `quality` is `{"ok", "codes", "symbols": {SYM: {"ok", "codes"}}}`, where the top-level `ok` is false
  if any symbol fails and `codes` is the union. When the gap check could not run (no calendar, or a day outside it)
  every symbol with bars carries `BARS_GAP_UNCHECKED`. `notes` lists skipped checks. `symbols` and `notes` are new
  keys; `ok` and `codes` keep their meaning, but `ok` is now false in cases it used to be true.
- Extra fields on existing answers, for the clone: `/quote` and `/option/quote` add `bp`, `ap`, `t`; `/option/quote`
  adds `snapshots: {OCC: {latestQuote: {bp, ap, bs, as, t, c}}}` (latest quote only, no greeks: use the chain for
  those); `/halt` adds `halted` (true for halted **and** unknown), `halted_at` (while halted) and `resumed_at` (while
  trading after a resume message); `/calendar` adds `days` (core `Calendar` rows `{date, open "HH:MM", close "HH:MM"}`),
  `start` and `end` (the requested range, which is also what the rows cover: the default is today to 14 days ahead, so
  pass the range you need), `as_of`, and `broker_time` (the broker's own clock from execution's `/clock` relay, null when
  the relay is absent or does not answer).

## `GET /halt/{symbol}`

```json
{
  "symbol": "AAPL",
  "state": "trading",
  "code": null, "reason": null, "since": null,
  "quote_only": false,
  "why_unknown": null,
  "luld": {"up": 11.0, "down": 9.0, "indicator": "B", "at": "2026-11-30T15:00:00+00:00"},
  "market_wide": {"halted": false, "level": null, "at": null},
  "covered": true
}
```

- `state`: `halted` | `trading` | `unknown`. `code` and `reason` are the last status message's `sc` and `rc`.
- `quote_only`: the symbol is `halted` but quoting has resumed (UTP `Q`); it is not a trading resumption.
- `why_unknown`: `HALT_FEED_NOT_COVERED` (no `statuses` and `lulds` subscription acknowledged, or the stream is
  down), `HALT_NO_EVIDENCE` (connected mid-session and the symbol has neither printed nor sent a status),
  `HALT_CODE_UNKNOWN` (a status code outside the documented tables).
- `luld` is null until a `lulds` message arrives for the symbol.
- `market_wide.halted` is true after a market-wide circuit breaker reason code until `MWCQ`. Execution maps it to kill
  state 1.
- `covered`: the halt feed is currently acknowledged and unbroken.

## `GET /calendar?start=YYYY-MM-DD&end=YYYY-MM-DD`

Defaults: today through 14 days (New York dates). At most 400 days.

```json
{
  "covers": {"start": "2026-11-20", "end": "2028-01-04"},
  "fetched_at": "2026-11-30T10:00:00+00:00",
  "age_s": 3600.0,
  "quality": {"ok": true, "codes": []},
  "sessions": [
    {"date": "2026-12-24", "open": "2026-12-24T09:30:00-05:00", "close": "2026-12-24T13:00:00-05:00", "half_day": true}
  ]
}
```

A date inside `covers` with no session row is a closed day. A date outside it is `503 CALENDAR_NOT_COVERED`. With no
validated calendar loaded (today's default: there is no source) the answer is `503 CALENDAR_UNAVAILABLE`, detail
`CALENDAR_NO_SOURCE` (see docs/alpaca-facts.md, "Open").

`age_s` is the seconds since `fetched_at` (a number). `quality` says whether the held calendar is sound: `codes` holds
`CALENDAR_NOT_COVERED` (it does not reach today and the next three sessions), `CALENDAR_STALE` (fetched more than 24 h
ago, or at an unknown or future time) and, while either holds, the last refresh failure (`CALENDAR_UNREACHABLE`,
`CALENDAR_HTTP_503`, ...), listed once. A calendar that is not sound is still served; `quality.ok` is false. It is
refreshed every six hours; a reply whose session rows stop before today's next three sessions is refused
(`CALENDAR_NOT_COVERED`) and the held calendar kept. The pages are described in the README ("calendar: stale or not
covered").

## `POST /arrival`

For TCA. Execution posts an arrival mark when an order arrives; the service snapshots the current quote (same path and
checks as `/quote` or `/option/quote`) and appends one row to `/data/arrivals/<engine>/<YYYY-MM-DD>.jsonl`, the engine
and date taken from the intent id (`qd-<engine>-<YYYYMMDD>-<hash>`).

Body: `{"intent_id": "qd-gap_hunter-20261130-0123456789abcdef", "symbol": "AAPL"}` or `{"intent_id": ..., "occ": "AAPL261218C00200000"}` (exactly one).
Row written: `{"intent_id", "bid", "ask", "ts"}` (`ts` is the quote's own time; bid or ask is null for an empty side).
The row is written whatever the quote's quality. Answer: the row plus `quality`, `usable`, `served_at`.
400 for a malformed body or intent id; 503 (nothing written) when the entitlement is not proven or the quote cannot be read.

## `GET /entitlement`

Answered even when the gate is closed.

```json
{
  "ok": true,
  "sip":  {"status": 200, "code": null, "checked_at": "2026-11-30T11:30:00+00:00"},
  "opra": {"status": 200, "code": null, "checked_at": "2026-11-30T11:30:00+00:00"}
}
```

`status` is the HTTP status of the probe (`feed=sip` latest-quote request; `feed=opra` option-chain request), or null
with a `code` when no status came back. `ok` is true only when both are 200 and no quote, bar, snapshot or
metadata request since has been refused with a 403 (a 403 on the news or corporate-actions route does not count).

## `GET /budget`

```json
{
  "rate_per_min": 1000, "default_per_min": 1000, "burst": 100, "tokens": 100, "used_last_min": 3,
  "halvings": 0, "cooldown_s": 0.0,
  "last_rate_headers": {"x-ratelimit-limit": "10000", "x-ratelimit-remaining": "9990", "x-ratelimit-reset": "1764514800"},
  "requests_sent": 12,
  "forbidden_by_route": {}
}
```

`rate_per_min` is halved by any 429 and never raised automatically; `halvings` counts them. A halved budget pages the
owner. `forbidden_by_route` counts the 403 answers of the data host on the routes that do not close the
entitlement gate, by route class (`news`, `corporate_actions`), since the service started. A 503 answered from the
5-minute cache is not a data-host answer and is not counted.

## `GET /streams`

Answered even when the gate is closed or the calendar is degraded. Counts, times and the configured P2 roots
only: no contract symbol, no price.

```json
{
  "sip":  {"state": "live", "connects": 1, "open_sockets": 1, "last_error": null,
           "last_message_at": "2026-12-15T14:31:02.120000+00:00", "quotes_subscribed": 10,
           "subscribed": {"lulds": 1, "quotes": 10, "statuses": 1, "trades": 10},
           "wanted": {"quotes": 10, "trades": 10}},
  "opra": {"state": "live", "connects": 1, "open_sockets": 1, "last_error": null,
           "last_message_at": "2026-12-15T14:31:02.480000+00:00", "quotes_subscribed": 400,
           "subscribed": {"quotes": 400, "trades": 400}, "wanted": {"quotes": 400, "trades": 400}},
  "p2":   {"roots": 10, "contracts_held": 400, "per_root": {"AAA": 40, "BBB": 40}, "failed_roots": 0,
           "last_run_at": "2026-12-15T14:41:13.900000+00:00"},
  "served_at": "2026-12-15T14:45:00+00:00"
}
```

`subscribed` counts, per channel, the symbols in the data host's subscription acknowledgement on the socket that is
open now: what the stream really carries. It is empty while no socket is open (`state` other than `live`), until the
host acknowledges again. `wanted` counts what the service has asked for (P2 and engines together; on SIP the `*` halt
channels are not in it, and the host's acknowledgement may list channels the service never asks for). `last_error` is
the reason code of the last disconnect and stays after a reconnect.
`p2` is null when no P2 symbols are configured. `per_root` counts, by configured root, the option quote contracts P2
picked for it that are still on the stream: one an engine's wants evicted (the quote cap) is not counted. A root whose
refresh failed keeps its previous contracts and is counted in `failed_roots`; one whose chain came back empty keeps
its previous ones and is not; one never refreshed holds 0. A pass that stopped part-way counts every root as failed.
`last_run_at` is when the last pass that finished ended.

## `GET /health`

The `quantdesk/health@1` contract (`contracts/health.schema.json`), validated before it is sent. `200` for `ok` and
`degraded`, `503` for `down`. Checks: `entitlement`, `stream_sip`, `stream_opra`, `halts`, `budget`, `calendar`,
`tape`, each `ok`, `degraded` or `down` with a reason code or null. From a 403 on the news or the
corporate-actions route until the next 200 on that same route, a check `route_news` or `route_corporate_actions` is
added after the others: `degraded`, code `DATA_ROUTE_FORBIDDEN_403`. It stays through any other answer (a 429, a
5xx, the end of the 5-minute cache) and while nobody asks the route; only a 200 removes it. It is never `down`, so
it cannot make the service `down`.

Two response headers carry the event-loop lag since the service started (`looplag.LoopLag`: a task that sleeps one
second and records how late it woke): `x-qd-loop-lag-max-ms` and `x-qd-loop-lag-p99-ms`. The body is the contract and
nothing else (the contract allows no other field), and the lag never changes the status. The same numbers go into the
P2 ledger's heartbeat rows (`lag`, with `tick_max_ms`, the worst wake since the previous tick) and `p2-report` prints
them (`loop_lag ...`).

### calendar: stale or not covered

A held calendar older than 24 h makes the `calendar` check `degraded`, code `CALENDAR_STALE`; one that does not
reach today and the next three sessions makes it `down`, code `CALENDAR_NOT_COVERED`. A calendar check that is not
`ok`, for any reason, makes the service `degraded` at most (HTTP 200), never `down`, and nothing stops serving.

### calendar: degraded

With no validated calendar the `calendar` check is `down` (code `CALENDAR_UNAVAILABLE`, `CALENDAR_NO_SOURCE`, ...) and a
`recording_window` check is `degraded` (`FIXED_WINDOW_0400_2000`), but the service status is only `degraded`
(HTTP 200): it still streams, records and reports, and the heartbeat to the api carries this same document. Any other
`down` check makes the service `down` as before. While degraded, every route in rule 3 above answers
`503 CALENDAR_UNAVAILABLE` (after the entitlement check, so an unproven entitlement is still reported first), and
`POST /arrival` writes nothing. `/entitlement`, `/budget`, `/streams` and `/health` always answer. A calendar that validates ends
the state.

## Streams are not part of the API

Engines never open the SIP or OPRA stream. The login allows one connection to each, and the service holds both.
