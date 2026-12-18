# Security

This repository is proprietary (see LICENSE). Its visibility is the owner's decision: it is temporarily public while the
desk is built, so nothing PRIVATE or RESTRICTED (host details, account facts, balances, key ids, course-derived text) may
be committed. It holds no credentials and must never hold one.

## Reporting

Report a suspected vulnerability or leak privately to the maintainers (`@Algorythmos-AI/maintainers`). Do not open a
public issue and do not put details in a commit message.

## Rules this code enforces

- Secrets are read only from files under `/run/secrets/` (compose file secrets). No environment variable or dotenv
  file is ever read for one, and no secret is printed, logged or returned except as a `SecretStr`.
- This service reads no account. Its only broker credential is a paper-account key pair (`qd_data_key_id`,
  `qd_data_secret_key`) used for data only: the trading host is unreachable by egress and refused in code (the REST
  client accepts no base but `https://data.alpaca.markets`). Its other secret files are `qd_publish_key` (heartbeat),
  `qd_hc_ping_key` (healthchecks pings), `qd_telegram_bot_token` and `qd_telegram_chat_id` (pages),
  `qd_pushover_app_token` and `qd_pushover_user_key` (pages, optional: missing, empty or the absent marker means
  Telegram only), and `qd_r2_account_id`, `qd_r2_key_id`, `qd_r2_secret_key` (tape archive).
- Pages (Telegram, Pushover, healthchecks.io) go through a scrubber that removes symbols, prices, amounts, URLs and
  account-like tokens, because a page leaves our hosts: Telegram and Pushover keep it on their servers and show it on a
  locked phone, and Telegram gives it to anyone who holds the bot token (`qd_telegram_bot_token`). The page secrets are
  read by core only.
- HTTP clients refuse redirects, and use plain `http` only to allow-listed qd-internal hosts (`api`, `execution`).
- gitleaks runs in pre-commit; CI scans the image with Trivy and writes an SBOM.

## If a key is exposed

Only the owner holds and rotates keys. Tell the owner at once; they revoke the key at the broker and replace the
secret file. No agent or script handles the key.
