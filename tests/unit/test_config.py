"""Credentials only from /run/secrets files; contracts vendored with a hash lock; jobs.yaml valid."""

from __future__ import annotations

import copy
import re
from pathlib import Path

import pytest
import yaml
from quantdesk_core.config import SECRETS_DIR, ConfigError
from quantdesk_core.contracts import assert_lock, contracts_dir, file_hashes

from quantdesk_market_data.rest import DataSecrets
from quantdesk_market_data.service import vendored_contracts_dir
from quantdesk_market_data.settings import Settings

ROOT = Path(__file__).resolve().parents[2]
SRC = ROOT / "src" / "quantdesk_market_data"


def write(d: Path, **files: str) -> None:
    for k, v in files.items():
        (d / k).write_text(v, encoding="utf-8")


def test_credentials_are_read_from_the_two_secret_files(tmp_path: Path) -> None:
    write(tmp_path, qd_data_key_id="KEYID\n", qd_data_secret_key=" SECRET \n")
    s = DataSecrets.load(tmp_path)
    assert s.qd_data_key_id.get_secret_value() == "KEYID" and s.qd_data_secret_key.get_secret_value() == "SECRET"
    assert "SECRET" not in repr(s) and "KEYID" not in repr(s)  # a SecretStr never prints
    assert str(SECRETS_DIR) == "/run/secrets"


def test_an_environment_variable_never_supplies_a_credential(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("qd_data_key_id", "FROM_ENV")
    monkeypatch.setenv("QD_DATA_KEY_ID", "FROM_ENV")
    monkeypatch.setenv("QD_DATA_SECRET_KEY", "FROM_ENV")
    monkeypatch.setenv("APCA_API_KEY_ID", "FROM_ENV")
    write(tmp_path, qd_data_secret_key="s")
    with pytest.raises(ConfigError, match="SECRET_MISSING"):
        DataSecrets.load(tmp_path)


def test_a_missing_or_empty_secret_file_refuses_to_start(tmp_path: Path) -> None:
    with pytest.raises(ConfigError):
        DataSecrets.load(tmp_path / "nope")
    write(tmp_path, qd_data_key_id="k", qd_data_secret_key="  \n")
    with pytest.raises(ConfigError, match="SECRET_EMPTY"):
        DataSecrets.load(tmp_path)


def test_the_source_never_reads_a_credential_from_the_environment_or_names_a_paper_host() -> None:
    text = {p: p.read_text(encoding="utf-8") for p in SRC.rglob("*.py")}
    for p, t in text.items():
        assert "paper-api" not in t and "dotenv" not in t and "APCA_API_KEY" not in t.replace("APCA-API-KEY-ID", ""), p
        if p.name not in {"settings.py", "__main__.py"}:
            assert "os.environ" not in t and "getenv" not in t, p
    for p in (SRC / "settings.py", SRC / "__main__.py"):
        for m in re.findall(r"""environ(?:\.get)?\(?\[?["']([A-Za-z_]+)""", text[p]):
            assert m.startswith("QD_MD_"), (p, m)  # settings only; no key, secret or token name


def test_settings_read_non_secret_values_with_a_floor_on_the_budget() -> None:
    s = Settings.from_env({"QD_MD_BUDGET_PER_MIN": "600", "QD_MD_DATA_DIR": "/x", "QD_MD_TAPE_BUCKET": "qd-t"})
    assert s.budget_per_min == 600 and s.tape_root == Path("/x/tape") and s.tape_bucket == "qd-t"
    assert Settings.from_env({}).budget_per_min == 1000
    for bad in ("3", "20000", "x"):
        with pytest.raises(ValueError, match=r"BUDGET|invalid"):
            Settings.from_env({"QD_MD_BUDGET_PER_MIN": bad})


def test_the_vendored_contracts_match_their_lock() -> None:
    assert len(assert_lock(vendored_contracts_dir())) == 64


def test_the_vendored_contracts_are_byte_identical_to_the_pinned_cores() -> None:
    mine, core = vendored_contracts_dir(), contracts_dir()
    assert file_hashes(mine) == file_hashes(core)
    assert (mine / "contracts.lock.json").read_bytes() == (core / "contracts.lock.json").read_bytes()


def test_a_drifted_vendored_contract_is_detected(tmp_path: Path) -> None:
    from quantdesk_core.contracts import ContractError

    for f in vendored_contracts_dir().glob("*.json"):
        (tmp_path / f.name).write_bytes(f.read_bytes())
    (tmp_path / "health.schema.json").write_text('{"changed": true}')
    with pytest.raises(ContractError, match="CONTRACT_MISMATCH"):
        assert_lock(tmp_path)


def test_core_is_pinned_by_commit() -> None:
    sha = (ROOT / "CORE_SHA").read_text().strip()
    assert re.fullmatch(r"[0-9a-f]{40}", sha)
    assert (ROOT / "requirements-core.txt").read_text().strip().endswith(f"@{sha}")


def test_the_core_pin_is_the_same_in_every_place() -> None:
    """CORE_SHA, requirements-core.txt, the version and short commit named in constraints-core.txt, and every
    quantdesk-core git URL in the tracked files name one commit, and the core installed is the version named."""
    import subprocess

    import quantdesk_core

    sha = (ROOT / "CORE_SHA").read_text().strip()
    assert (ROOT / "requirements-core.txt").read_text().strip() == (
        f"quantdesk-core @ git+https://github.com/Algorythmos-AI/quantdesk-core.git@{sha}"
    )
    named = re.findall(r"core (\d+\.\d+\.\d+) \(([0-9a-f]{7,40})\)", (ROOT / "constraints-core.txt").read_text())
    assert named, "constraints-core.txt names no core version and commit"
    for version, short in named:
        assert sha.startswith(short) and version == quantdesk_core.__version__
    files = subprocess.run(["git", "ls-files"], cwd=ROOT, capture_output=True, text=True, check=True).stdout.split()
    urls = 0
    for name in files:
        try:
            text = (ROOT / name).read_text(encoding="utf-8")
        except (OSError, UnicodeDecodeError):
            continue
        for ref in re.findall(r"quantdesk-core(?:\.git)?@([0-9a-f]{7,40})", text):
            urls += 1
            assert ref == sha, f"{name} pins quantdesk-core at {ref}, CORE_SHA is {sha}"
    assert urls >= 1


def test_jobs_yaml_is_valid_and_has_the_scheduled_jobs() -> None:
    import sys

    sys.path.insert(0, str(ROOT / "scripts"))
    import check_jobs

    doc = yaml.safe_load((ROOT / "jobs.yaml").read_text())
    assert check_jobs.problems(doc) == []
    by = {j["name"]: j for j in doc["jobs"]}
    assert (
        by["entitlement-probe"]["calendar"] == "Mon..Fri 06:30" and by["tape-archive"]["calendar"] == "Mon..Fri 17:00"
    )
    assert not any(z in j["calendar"] for j in doc["jobs"] for z in ("UTC", "America"))


def test_the_tape_prune_runs_on_weekdays_at_22_30_after_the_archive_and_the_evening_p2_report() -> None:
    import sys

    sys.path.insert(0, str(ROOT / "scripts"))
    import check_jobs

    doc = yaml.safe_load((ROOT / "jobs.yaml").read_text())
    by = {j["name"]: j for j in doc["jobs"]}
    prune, archive = by["tape-prune"], by["tape-archive"]
    assert prune["args"] == ["prune", "--delete"] and prune["calendar"] == "Mon..Fri 22:30"
    # Every job shares one job address on the host, so nothing else may run when the prune starts at 22:30:
    prune_start = 22 * 3600 + 30 * 60
    # the archive (17:00) has ended by its own timeout,
    assert 17 * 3600 + archive["timeout_s"] <= prune_start
    # and p2-report, run by hand after the 20:00 close and started by 21:30, has ended: it takes 40 minutes or more,
    # so an hour is allowed for it (defect 5).
    p2_report_latest_start, p2_report_allowance = 21 * 3600 + 30 * 60, 3600
    assert p2_report_latest_start >= 20 * 3600 and p2_report_latest_start + p2_report_allowance <= prune_start
    without = copy.deepcopy(doc)
    without["jobs"] = [j for j in doc["jobs"] if j["name"] != "tape-prune"]
    assert check_jobs.problems(without) == ["tape-prune: missing"]
    listing_only = copy.deepcopy(doc)
    next(j for j in listing_only["jobs"] if j["name"] == "tape-prune")["args"] = ["prune"]
    assert check_jobs.problems(listing_only)
    # the retention the timer runs with when the owner sets none
    assert Settings.from_env({}).tape_retention_days == "7" and Settings().tape_retention_days == "7"


def test_jobs_yaml_that_breaks_the_rules_is_refused() -> None:
    import sys

    sys.path.insert(0, str(ROOT / "scripts"))
    import check_jobs

    good = yaml.safe_load((ROOT / "jobs.yaml").read_text())
    wrong_time = copy.deepcopy(good)
    wrong_time["jobs"][0]["calendar"] = "Mon..Fri 07:30"
    assert check_jobs.problems(wrong_time)
    wrong_project = copy.deepcopy(good)
    wrong_project["jobs"][1]["project"] = "execution"
    assert check_jobs.problems(wrong_project)
    with_zone = copy.deepcopy(good)
    with_zone["jobs"][0]["calendar"] = "Mon..Fri 06:30 America/New_York"
    assert check_jobs.problems(with_zone)


def test_the_archive_stops_starting_work_600_s_before_its_unit_kills_it_and_has_room_for_a_backlog() -> None:
    """The archive's deadline sits inside the unit's time limit (jobs.yaml `timeout_s`, rendered as RuntimeMaxSec), with
    600 s for an object in flight (120 s client timeout per try), the manifest and the exit. One ~5 GiB session took
    about 17 minutes to send, so the deadline must leave room for at least two: a missed night plus the new one."""
    from quantdesk_market_data.__main__ import ARCHIVE_DEADLINE_S

    doc = yaml.safe_load((ROOT / "jobs.yaml").read_text())
    archive = {j["name"]: j for j in doc["jobs"]}["tape-archive"]
    assert archive["timeout_s"] >= ARCHIVE_DEADLINE_S + 600
    assert ARCHIVE_DEADLINE_S >= 2 * 17 * 60
    # and it has ended (17:00 New York plus the limit) well before the 19:30 host backup and the 20:00 close
    assert 17 * 3600 + archive["timeout_s"] + 60 <= 19 * 3600 + 30 * 60


def test_the_tape_encoder_count_comes_from_the_environment_and_a_bad_one_is_refused_at_start() -> None:
    assert Settings.from_env({}).tape_encoders == 2  # assumes the 2.5 CPU cap; 1 is a compose change, not a release
    assert Settings.from_env({"QD_MD_TAPE_ENCODERS": "1"}).tape_encoders == 1
    assert Settings.from_env({"QD_MD_TAPE_ENCODERS": "4"}).tape_encoders == 4
    for bad in ("0", "5", "", "two", "-1", "1.5", " 2"):
        with pytest.raises(ValueError, match="QD_MD_TAPE_ENCODERS"):
            Settings.from_env({"QD_MD_TAPE_ENCODERS": bad})
