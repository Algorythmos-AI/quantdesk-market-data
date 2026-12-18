# AGENTS.md: rules for automated contributors in quantdesk-market-data

This is the market-data service of a live-money trading platform. It holds the data credentials and the login's only
SIP and OPRA connections. A defect here feeds every engine and the execution gateway.

## Owner-only (D-030)

The owner alone:

- opens and funds the brokerage account;
- holds and enters keys;
- sets every dollar limit;
- arms trading sessions.

Agents never see a key, reach the host or the cloud project, arm trading, or place an order.

## Rules

1. **Real money, no dummies.** Nothing that ships may contain a shadow mode, paper profile, simulator, fixture switch
   or dry-run flag. Test doubles live only under `tests/`; `scripts/check_no_test_doubles.py` fails the build on any
   shipped file or folder named `*fake*`, `*stub*`, `*shadow*`, `*sim*` or `tests`, and CI checks the image too.
2. **Keys are the owner's.** No code, script or test reads, writes, prints or hard-codes a credential. Secrets come
   only from `/run/secrets/<name>` files (`quantdesk_core.config.FileSecrets`): `qd_data_key_id`,
   `qd_data_secret_key` (the only broker credential: a paper-account key pair used for data only; the trading host is
   unreachable by egress and refused in code), `qd_publish_key`, `qd_hc_ping_key`, `qd_telegram_bot_token`,
   `qd_telegram_chat_id`, `qd_pushover_app_token` and `qd_pushover_user_key` (optional: read by core only),
   `qd_r2_account_id`, `qd_r2_key_id`, `qd_r2_secret_key`. No dotenv, no environment variable for a secret.
3. **Copy, never import, from `trading-lab-research`**, read only through `git -C <your trading-lab-research clone> show
   96b66c09:<path>`. Every ported file starts with `# Ported from trading-lab-research@96b66c09 <path>; changes: ...`.
   Nothing RESTRICTED is copied: no `research/specs/**`, no `knowledge/**`, no hypothesis or decision prose, no setup
   names, no headlines.
4. **D-016.** No `Co-Authored-By` trailer and no AI-tool mention anywhere: commits, PR text, code, docs. Author and
   committer: `skalaliya <skalaliya@gmail.com>`.
5. **Python 3.12, `mypy --strict`, ruff, pytest, hypothesis.** Hash-locked requirements (`make lock`). Tests run with
   the network blocked (`tests/conftest.py`).
6. **Branches and releases.** Branch from `origin/integration`, open the PR into `integration` only when `make ci`
   passes and your own review found nothing; the `ci` checks (`test`, `image`) must pass; it is squash-merged. The owner
   merges. `main` is the release branch: it takes only a release PR from `integration`, merged by the owner with a merge
   commit, never squashed. The first release (#7, 2026-12-06) is on `main`. The host deploys by image digest, so a merge
   to `main` changes nothing that runs until the owner's `qd-deploy`; `qd-deploy-notify` in quantdesk-infra pages when
   `main`'s image is newer than the host's.
7. **Contracts** are vendored from quantdesk-core with `contracts.lock.json`. Never edit them here; change core.
8. **Fail closed.** A check that cannot prove it is safe raises a `FailClosedError` with reason codes, or answers
   `unknown`/503. Never add a fallback: not another feed, not a weekday calendar, not "assume not halted".
9. **The data rules** (each has a named test; do not weaken one without a new test that says why):
   - a data request names `sip` (stocks) or `opra` (options), and `PAUSED_FEEDS` raises before any request;
   - one connection per stream; a 406 pages and backs off, never a second connection;
   - a 429 halves the budget and pages, and is never retried; the budget never climbs by itself;
   - SIP and OPRA must answer 200 or nothing is served; the entitlement probe job never opens a stream;
   - halt state is `halted`, `trading` or `unknown`; silence is never `trading`;
   - a quote stamped in the future (#725) is refused, on the stream and the REST path.
10. **Every known failure gets a named test** that fails without the fix.
11. **Pages carry no symbol, price or account number.** Logs are structured JSON, one event per line, no secrets.
12. **Time.** Market logic in America/New_York via zoneinfo; storage in UTC ISO-8601 with an offset; never naive.
