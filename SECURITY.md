# Security

This repository is private and proprietary (see LICENSE). It holds no credentials and must never hold one.

## Reporting

Report a suspected vulnerability or leak privately to the maintainers (`@Algorythmos-AI/maintainers`). Do not open a
public issue and do not put details in a commit message.

## Rules this code enforces

- Secrets are read only from files under `/run/secrets/` (compose file secrets). No environment variable or dotenv
  file is ever read for one, and no secret is printed, logged or returned except as a `SecretStr`.
- This service reads no account and holds no trading key; the only credential it holds is the data-only key pair, as two secret files.
- Pages (ntfy, healthchecks.io) go through a scrubber that removes symbols, prices, amounts, URLs and account-like
  tokens, because the ntfy topic is readable by anyone who knows it.
- HTTP clients refuse redirects and plain `http`.
- gitleaks runs in pre-commit; CI scans the image with Trivy and writes an SBOM.

## If a key is exposed

Only the owner holds and rotates keys. Tell the owner at once; they revoke the key at the broker and replace the
secret file. No agent or script handles the key.
