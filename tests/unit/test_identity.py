"""One service name for the health document and the key id; no machine-local path in any lock file."""

from __future__ import annotations

import sys
from pathlib import Path

from quantdesk_core.contracts import errors as contract_errors

from quantdesk_market_data import API_KEY_ID, SERVICE_NAME
from quantdesk_market_data.settings import Settings
from tests.helpers import make_service

ROOT = Path(__file__).resolve().parents[2]


async def test_d3_the_health_document_reports_the_service_name_the_api_scopes_use(tmp_path: Path) -> None:
    svc, _, _ = make_service(tmp_path)
    doc = svc.health()
    assert (
        SERVICE_NAME == "market-data" and doc["service"] == "market-data"
    )  # the api's `services` scope and expected_services
    assert API_KEY_ID == "market-data-1" and Settings.from_env({}).api_key_id == API_KEY_ID
    assert contract_errors("health", doc) == []


def test_d8_no_local_path_is_in_any_requirements_or_constraints_file() -> None:
    sys.path.insert(0, str(ROOT / "scripts"))
    import check_requirements_paths as c

    assert c.offenders(ROOT) == []


def test_d8_the_check_finds_a_scratch_path(tmp_path: Path) -> None:
    sys.path.insert(0, str(ROOT / "scripts"))
    import check_requirements_paths as c

    (tmp_path / "requirements.txt").write_text("# uv pip compile -c /private/tmp/x/core.txt\nfoo==1\n")
    (tmp_path / "requirements-dev.txt").write_text("    #   -c /Users/someone/work/c.txt\n")
    (tmp_path / "constraints-core.txt").write_text("foo==1\n")
    assert [o.split(":")[0] for o in c.offenders(tmp_path)] == ["requirements-dev.txt", "requirements.txt"]
