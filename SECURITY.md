# Security

This repository is private and proprietary (see LICENSE). It holds no credentials and must never hold one.

## Reporting

Report a suspected vulnerability or leak privately to the maintainers (`@Algorythmos-AI/maintainers`). Do not open a
public issue and do not put details in a commit message.

## Rules this code enforces

- Secrets are read only from files under `/run/secrets/` (compose file secrets). No environment variable or dotenv
  file is ever read for one, and no secret is printed, logged or returned except as a `SecretStr`.
- This service reads no account and holds no trading key; the only credential it holds is the data-only key pair, as two secret files.
- Pages (Telegram, healthchecks.io) go through a scrubber that removes symbols, prices, amounts, URLs and account-like
  tokens, because a page leaves our hosts: Telegram keeps it on its servers, shows it on a locked phone, and gives it to
  anyone who holds the bot token (`qd_telegram_bot_token`, read by core only).
- HTTP clients refuse redirects and plain `http`.
- gitleaks runs in pre-commit; CI scans the image with Trivy and writes an SBOM.

## If a key is exposed

Only the owner holds and rotates keys. Tell the owner at once; they revoke the key at the broker and replace the
secret file. No agent or script handles the key.
