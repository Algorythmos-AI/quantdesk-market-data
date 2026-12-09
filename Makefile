# quantdesk-market-data. Python repos share one venv at ../.venv (brief rule 7); CI passes VENV=.venv.
VENV ?= ../.venv
BIN := $(VENV)/bin
PY := $(BIN)/python
IMAGE ?= quantdesk-market-data:local
CORE_SHA := $(shell cat CORE_SHA)

.PHONY: p2-report tape-prune lockpaths ci bootstrap core lint format typecheck test contracts contracts-write doubles jobs docker lock

ci: lint typecheck test contracts doubles jobs lockpaths

# Dependencies: the hash-locked set, then quantdesk-core at the pinned commit (git dependencies cannot carry hashes).
# Locally the core clone must be checked out at CORE_SHA; CI installs from the repository at that commit.
bootstrap:
	uv pip install --python $(PY) --require-hashes -r requirements-dev.txt
	$(MAKE) core

core:
	@test "$$(git -C ../quantdesk-core rev-parse HEAD)" = "$(CORE_SHA)" || { echo "../quantdesk-core is not at $(CORE_SHA)" >&2; exit 1; }
	uv pip install --python $(PY) --no-deps ../quantdesk-core

lint:
	$(BIN)/ruff check src scripts tests
	$(BIN)/ruff format --check src scripts tests

format:
	$(BIN)/ruff format src scripts tests
	$(BIN)/ruff check --fix src scripts tests

typecheck:
	$(BIN)/mypy

test:
	$(BIN)/pytest

contracts:
	$(PY) scripts/contracts_hash.py --check

contracts-write:
	$(PY) scripts/contracts_hash.py --write

doubles:
	$(PY) scripts/check_no_test_doubles.py src/quantdesk_market_data

lockpaths:
	$(PY) scripts/check_requirements_paths.py .

jobs:
	$(PY) scripts/check_jobs.py jobs.yaml

docker:
	docker build -t $(IMAGE) .

lock:
	uv pip compile pyproject.toml --generate-hashes --universal --python-version 3.12 -c constraints-core.txt -o requirements.txt
	uv pip compile pyproject.toml --extra dev --generate-hashes --universal --python-version 3.12 -c constraints-core.txt -o requirements-dev.txt
	uv pip compile requirements-build.in --generate-hashes --universal --python-version 3.12 -o requirements-build.txt

# The numbers for the P2 session record: make p2-report DAY=2026-12-07
# (on the host: docker compose -p qd-market-data run --rm job p2-report --day 2026-12-07)
DAY ?= $(shell date +%Y-%m-%d)
p2-report:
	$(PY) -m quantdesk_market_data p2-report --day $(DAY)

# The tape prune's LISTING (nothing is deleted): which local sessions are past QD_MD_TAPE_RETENTION_DAYS (default 7)
# and fully covered by verified upload receipts. The deletion runs as the tape-prune job (jobs.yaml, 20:30 New York).
# (on the host: docker compose -p qd-market-data run --rm job prune            the listing
#               docker compose -p qd-market-data run --rm job prune --delete   the deletion)
tape-prune:
	$(PY) -m quantdesk_market_data prune
