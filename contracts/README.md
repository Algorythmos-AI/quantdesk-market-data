# QuantDesk contracts

JSON Schema (draft 2020-12) is the source of truth for every document that crosses a service boundary. Python and
TypeScript types are generated from these files; nothing is hand-copied.

| File | Producer → consumer |
|---|---|
| `intent.schema.json` | an engine → quantdesk-execution. An order intent; its `intent_id` is derived from its terms (`quantdesk_core.ids`). |
| `order_event.schema.json` | quantdesk-execution → journal and quantdesk-api. One step of an order's life; `raw` is the broker's answer as a JSON string. |
| `control.schema.json` | owner and services → quantdesk-execution. `arm`, `disarm`, `kill`, `kill_clear`, `lease`. |
| `snapshot.schema.json` | quantdesk-execution → quantdesk-api → console. Per-engine state; numbers and codes only. 0.2.0 adds optional `mark_price`/`mark_at` per position, `entries_off_codes`/`disarmed_codes` per engine, and `gross_usd`, `broker_position_count`, `deliveries[]` (ids only, never a symbol) on the account. |
| `readiness.schema.json` | owner (`/data/config/readiness.json`) → quantdesk-api `GET /readiness` → console. Phase table and go-live checklist; short printable-ASCII text, bounded. |
| `calendar.schema.json` | quantdesk-market-data `/calendar` → quantdesk-api `GET /calendar` → console. Every date in the range; a closed day has `open`/`close` null. |
| `health.schema.json` | every service → quantdesk-api. Codes only. |
| `ingest_radar.schema.json` | cloud routine → quantdesk-api. A copy of the production dashboard's radar edition schema. |
| `ingest_options_edition.schema.json` | cloud routine → quantdesk-api. A copy of the production options edition schema. |
| `ingest_journal.schema.json` | research environment → quantdesk-api. A copy of the production trade-journal schema. |

## Rules

- Every object is closed (`additionalProperties: false`); a test fails on any object that is not.
- Times are strings with an explicit offset (`pattern`, since `format` is not enforced by default).
- Patterns are written so ajv (ECMA-262, `u` flag) and Python agree: digits are `[0-9]` (never `\d`), and an anchored
  pattern ends with `(?![\s\S])` ("end of input" in both engines; Python's `$` also matches before a final newline).
  `quantdesk_core.contracts` validates with ASCII-only regexes. `tests/parity/pattern_cases.json` (from
  `scripts/pattern_cases.py`) holds every pattern's verdict on hostile inputs; a TypeScript consumer runs
  `node scripts/ajv_parity.mjs <path to its ajv>` in CI and must get 100% agreement. Checked against ajv 8.20.0 on
  2026-11-29: 3699 of 3699 cases agree.
- Entries are day orders with `ttl_s` 1 to 600; `gtc` is allowed only for `protect` (intraday only).
- `account_ref` is an opaque label (`live-main`), never an account number: it may not hold a run of four digits.
- Reason codes are `[A-Z0-9_]{2,32}`. The snapshot holds no free text: every string has a pattern, enum or const.
- The three ingest files are mechanical copies of `trading-lab-research@96b66c09` `dashboard/src/lib/{radar,options,journal}.schema.json`:
  only `$schema`, `$id`, `definitions` → `$defs` and the pattern spelling above (same accept set under ajv) changed, so the routines can send the same document to both
  targets unchanged. Their `schema` consts (`stocksdelta/...`) are the production ones. Do not add fields to them.
- A breaking change bumps the document's `schema` const (`quantdesk/intent@1` → `@2`).
- An optional field added to a closed object is not breaking for readers: every earlier document still validates, so
  the const stays. It is breaking for a reader still on the old bundle, which refuses the new field: deploy the
  readers (quantdesk-api, the console) before the producer starts sending it.

## The lock

`contracts.lock.json` holds the sha256 of every `*.schema.json` file and a bundle digest over all of them.

```
python scripts/contracts_hash.py --write   # after a change, committed with it
python scripts/contracts_hash.py --check   # CI, here and in every consumer
```

Consumers vendor this folder with its lock and `scripts/contracts_hash.py` (standard library only) and run the check
in CI. At runtime `quantdesk_core.contracts.assert_lock()` raises `ContractError(CONTRACT_MISMATCH)`, which is a
disarm reason.
