"""The tape prune: a local session is deleted only when its upload receipt accounts for every byte of it."""

from __future__ import annotations

import datetime as dt
import json
import logging
import os
import time
from pathlib import Path
from typing import Any

import httpx
import pytest
import yaml
from quantdesk_core.sanitise import is_page_safe

from quantdesk_market_data import logs
from quantdesk_market_data.__main__ import _prune, main
from quantdesk_market_data.archive import RECEIPTS, sealed, upload, upload_all
from quantdesk_market_data.errors import PruneRefused
from quantdesk_market_data.logs import JsonFormatter
from quantdesk_market_data.prune import OUT_OF_TIME, PRUNING, retention_days, run
from quantdesk_market_data.settings import Settings
from quantdesk_market_data.tape import DEGRADED_MARK, HEAD, MANIFEST, sha256_file
from tests.unit.test_tape import MemoryStore, Reply, rec

BUCKET = "qd-md-tape"
DAYS = ("2026-11-16", "2026-11-17", "2026-11-18", "2026-11-30")
NOW = dt.datetime(2026, 12, 1, 15, 0, tzinfo=dt.UTC)  # 10:00 New York: the current session is 2026-12-01
OLD = "2026-11-16"


def at(day: str) -> dt.datetime:
    return dt.datetime.fromisoformat(f"{day}T15:00:00+00:00")


def archived(root: Path, days: tuple[str, ...] = DAYS, degraded: bool = False) -> MemoryStore:
    """Sessions recorded, sealed and uploaded the way the service and the archive job do it: two streams, two parts
    of one of them, a manifest, a verified receipt each."""
    r = rec(root, calendar_degraded=lambda: degraded)
    store = MemoryStore()
    for day in days:
        r.record("sip", [{"T": "q", "n": 1, "day": day}], at(day))
        r.record("opra", [{"T": "q", "n": 2, "pad": "x" * 500}], at(day))
        r.flush()
        r.record("sip", [{"T": "t", "n": 3}], at(day))
        r.flush()
        assert r.seal(day) is not None
        assert upload(root / day, store, BUCKET)["verified"]
    store.heads = store.lists = 0  # the archive asks before its first PUT; only the prune's own asking is counted
    return store


def tree(root: Path) -> dict[str, bytes | str]:
    """Every path under `root` with its bytes (a link: where it points), to prove nothing changed."""
    out: dict[str, bytes | str] = {}
    for p in sorted(root.rglob("*")):
        if p.name == "tape.lock":  # the lock file a deleting run leaves; it is never part of the tape
            continue
        rel = str(p.relative_to(root))
        out[rel] = f"-> {os.readlink(p)}" if p.is_symlink() else (p.read_bytes() if p.is_file() else "dir")
    return out


def prune(root: Path, retention: int = 7, delete: bool = True, now: dt.datetime = NOW) -> dict[str, Any]:
    out = run(root, BUCKET, retention, now, delete=delete)
    return {v.session: v for v in out.sessions}


def receipt(root: Path, day: str = OLD) -> Path:
    return root / RECEIPTS / f"{day}.json"


def edit_receipt(root: Path, change: Any, day: str = OLD) -> None:
    doc = json.loads(receipt(root, day).read_text())
    change(doc)
    receipt(root, day).write_text(json.dumps(doc))


# ---- what keeps a session ----
def test_a_session_with_no_receipt_is_kept(tmp_path: Path) -> None:
    archived(tmp_path)
    receipt(tmp_path).unlink()
    before = tree(tmp_path / OLD)
    got = prune(tmp_path)
    assert got[OLD].action == "unproven" and got[OLD].codes == ["PRUNE_NO_VERIFIED_RECEIPT"]
    assert tree(tmp_path / OLD) == before  # every file is still there
    assert got["2026-11-17"].action == "deleted"  # the session beside it, fully receipted, went


@pytest.mark.parametrize(
    ("change", "code"),
    [
        (lambda d: d.update(verified=False), "PRUNE_NO_VERIFIED_RECEIPT"),
        (lambda d: d.update(verified="yes"), "PRUNE_NO_VERIFIED_RECEIPT"),
        (lambda d: d.update(bucket="qd-another"), "PRUNE_RECEIPT_OTHER_BUCKET"),
        (lambda d: d.update(session="2026-11-17"), "PRUNE_RECEIPT_OTHER_SESSION"),
        (lambda d: d.update(objects=[]), "PRUNE_RECEIPT_UNREADABLE"),
        (lambda d: d.update(manifest_sha256="0" * 64), "PRUNE_RECEIPT_UNREADABLE"),
        (lambda d: d["objects"][0].update(bytes=True), "PRUNE_RECEIPT_UNREADABLE"),
        (lambda d: d["objects"][0].update(sha256="not-a-hash"), "PRUNE_RECEIPT_UNREADABLE"),
        (lambda d: d["objects"].append(dict(d["objects"][0])), "PRUNE_RECEIPT_UNREADABLE"),
    ],
)
def test_a_receipt_that_is_unverified_for_another_bucket_or_unreadable_keeps_the_session(
    tmp_path: Path, change: Any, code: str
) -> None:
    archived(tmp_path)
    edit_receipt(tmp_path, change)
    before = tree(tmp_path / OLD)
    got = prune(tmp_path)
    assert got[OLD].codes == [code] and tree(tmp_path / OLD) == before


def test_a_checksum_mismatch_keeps_the_session(tmp_path: Path) -> None:
    archived(tmp_path)
    part = tmp_path / OLD / "sip-0001.jsonl.gz"
    body = bytearray(part.read_bytes())
    body[-1] ^= 0xFF  # the same size, one byte different from what was uploaded
    part.write_bytes(bytes(body))
    before = tree(tmp_path / OLD)
    got = prune(tmp_path)
    assert got[OLD].codes == ["PRUNE_CHECKSUM_MISMATCH"] and tree(tmp_path / OLD) == before


def test_a_size_mismatch_keeps_the_session(tmp_path: Path) -> None:
    archived(tmp_path)
    part = tmp_path / OLD / "opra-0001.jsonl.gz"
    part.write_bytes(part.read_bytes() + b"\x00")
    before = tree(tmp_path / OLD)
    got = prune(tmp_path)
    assert got[OLD].codes == ["PRUNE_SIZE_MISMATCH"] and tree(tmp_path / OLD) == before


def test_a_receipt_whose_size_or_checksum_field_is_wrong_keeps_the_session(tmp_path: Path) -> None:
    archived(tmp_path)

    def wrong_part_sha(d: dict[str, Any]) -> None:
        next(o for o in d["objects"] if o["key"].endswith("sip-0002.jsonl.gz"))["sha256"] = "a" * 64

    edit_receipt(tmp_path, wrong_part_sha)
    assert prune(tmp_path)[OLD].codes == ["PRUNE_CHECKSUM_MISMATCH"] and (tmp_path / OLD / MANIFEST).exists()


def test_one_part_without_a_receipt_keeps_the_whole_session(tmp_path: Path) -> None:
    archived(tmp_path)

    def drop_one(d: dict[str, Any]) -> None:
        d["objects"] = [o for o in d["objects"] if not o["key"].endswith("sip-0002.jsonl.gz")]

    edit_receipt(tmp_path, drop_one)
    before = tree(tmp_path / OLD)
    got = prune(tmp_path)
    assert got[OLD].codes == ["PRUNE_FILE_WITHOUT_RECEIPT"]
    assert tree(tmp_path / OLD) == before  # not even the parts that do have a receipt were deleted


def test_a_part_the_receipt_names_but_the_folder_lacks_keeps_the_session(tmp_path: Path) -> None:
    archived(tmp_path)
    (tmp_path / OLD / "sip-0002.jsonl.gz").unlink()
    assert prune(tmp_path)[OLD].codes == ["PRUNE_RECEIPT_FILE_MISSING"] and (tmp_path / OLD / MANIFEST).exists()


@pytest.mark.parametrize(
    ("name", "code"),
    [
        ("sip-0003.jsonl.gz", "PRUNE_FILE_WITHOUT_RECEIPT"),  # a part written after the upload
        ("notes.txt", "PRUNE_UNKNOWN_FILE"),
        ("sip-0004.jsonl.gz.tmp", "PRUNE_WRITE_IN_FLIGHT"),  # atomic_write's temporary name: a write in flight
    ],
)
def test_a_file_nothing_accounts_for_keeps_the_whole_session(tmp_path: Path, name: str, code: str) -> None:
    archived(tmp_path)
    (tmp_path / OLD / name).write_bytes(b"x")
    before = tree(tmp_path / OLD)
    assert prune(tmp_path)[OLD].codes == [code] and tree(tmp_path / OLD) == before


def test_an_unsealed_session_is_kept_whatever_its_age(tmp_path: Path) -> None:
    archived(tmp_path)
    (tmp_path / OLD / MANIFEST).unlink()
    assert prune(tmp_path)[OLD].codes == ["PRUNE_NOT_SEALED"] and (tmp_path / OLD / "sip-0001.jsonl.gz").exists()


# ---- retention ----
def test_prune_refuses_a_retention_that_is_unset_in_code(tmp_path: Path) -> None:
    archived(tmp_path / "tape")
    before = tree(tmp_path)
    with pytest.raises(PruneRefused) as e:
        retention_days(None)
    assert e.value.codes == ("TAPE_RETENTION_UNSET",)
    s = Settings(data_dir=tmp_path, tape_bucket=BUCKET, tape_retention_days=None)
    assert _prune(s, True, NOW) == 2 and tree(tmp_path) == before
    assert Settings().tape_retention_days == "7" and Settings.from_env({}).tape_retention_days == "7"  # not set: 7


@pytest.mark.parametrize("raw", ["", "  "])
def test_a_retention_set_but_empty_is_malformed_and_refused_not_the_default(tmp_path: Path, raw: str) -> None:
    archived(tmp_path / "tape")
    before = tree(tmp_path)
    s = Settings.from_env(
        {"QD_MD_DATA_DIR": str(tmp_path), "QD_MD_TAPE_BUCKET": BUCKET, "QD_MD_TAPE_RETENTION_DAYS": raw}
    )
    assert s.tape_retention_days == raw  # what the owner wrote, not 7
    with pytest.raises(PruneRefused) as e:
        retention_days(raw)
    assert e.value.codes == ("TAPE_RETENTION_INVALID",)
    assert _prune(s, True, NOW) == 2 and tree(tmp_path) == before


@pytest.mark.parametrize("raw", ["0", "-1", "abc", "1.5", "7d", "0x10", "\u0667"])
def test_prune_refuses_a_retention_under_one_day_or_not_a_whole_number(tmp_path: Path, raw: str) -> None:
    archived(tmp_path / "tape")
    before = tree(tmp_path)
    with pytest.raises(PruneRefused) as e:
        retention_days(raw)
    assert e.value.codes == ("TAPE_RETENTION_INVALID",)
    s = Settings.from_env(
        {"QD_MD_DATA_DIR": str(tmp_path), "QD_MD_TAPE_BUCKET": BUCKET, "QD_MD_TAPE_RETENTION_DAYS": raw}
    )
    assert (
        _prune(s, True, NOW) == 2 and tree(tmp_path) == before
    )  # the service's settings still load: only prune refuses
    with pytest.raises(PruneRefused):
        run(tmp_path / "tape", BUCKET, 0, NOW, delete=True)


def test_prune_refuses_without_the_bucket_the_receipts_are_checked_against(tmp_path: Path) -> None:
    archived(tmp_path / "tape")
    before = tree(tmp_path)
    for bucket in (None, "trading-backups"):
        assert _prune(Settings(data_dir=tmp_path, tape_bucket=bucket, tape_retention_days="7"), True, NOW) == 2
    assert _prune(Settings(data_dir=tmp_path / "nowhere", tape_bucket=BUCKET, tape_retention_days="7"), True, NOW) == 2
    assert tree(tmp_path) == before


def test_a_session_inside_the_retention_is_kept(tmp_path: Path) -> None:
    archived(tmp_path)
    got = prune(tmp_path, retention=14)  # 2026-11-16 closed 14 d 17 h before NOW; 11-17 closed 13 d 17 h before
    assert got["2026-11-16"].action == "deleted"
    assert got["2026-11-17"].codes == ["PRUNE_WITHIN_RETENTION"] and (tmp_path / "2026-11-17" / MANIFEST).exists()
    exactly = dt.datetime(2026, 12, 1, 22, 0, tzinfo=dt.UTC)  # 14 days to the second after 11-17's 17:00 close
    assert prune(tmp_path, 14, now=exactly)["2026-11-17"].action == "kept"
    assert prune(tmp_path, 14, now=exactly + dt.timedelta(seconds=1))["2026-11-17"].action == "deleted"


def test_the_current_and_the_most_recent_sessions_are_never_pruned(tmp_path: Path) -> None:
    archived(tmp_path)  # every session receipted
    r = rec(tmp_path)
    r.record("sip", [{"T": "q"}], NOW)  # the session being written now (2026-12-01), unsealed
    r.flush()
    far = NOW + dt.timedelta(days=400)  # a clock far ahead: every session is past any retention
    got = prune(tmp_path, retention=1, now=far)
    assert got["2026-12-01"].codes == ["PRUNE_MOST_RECENT_SESSION"]  # the newest folder on disk
    assert got["2026-11-30"].codes == ["PRUNE_MOST_RECENT_SESSION"]  # the newest sealed one: the chain's link
    assert (tmp_path / "2026-12-01" / "sip-0001.jsonl.gz").exists() and (tmp_path / "2026-11-30" / MANIFEST).exists()
    assert [s for s, v in got.items() if v.action == "deleted"] == ["2026-11-16", "2026-11-17", "2026-11-18"]
    # the session the clock says is current is kept even when it is sealed, receipted and not the newest folder
    again = prune(tmp_path, retention=1, now=at("2026-11-30"))
    assert again["2026-11-30"].codes == ["PRUNE_CURRENT_SESSION"]


# ---- the listing ----
def test_without_delete_nothing_is_deleted_and_the_listing_carries_the_sizes(tmp_path: Path) -> None:
    archived(tmp_path)
    before = tree(tmp_path)
    got = prune(tmp_path, delete=False)
    assert tree(tmp_path) == before  # not a byte, not a new file, not a new folder
    size = sum(p.stat().st_size for p in (tmp_path / OLD).iterdir())
    assert got[OLD].action == "would_delete" and got[OLD].files == 4 and got[OLD].bytes == size
    assert [s for s, v in got.items() if v.action == "would_delete"] == ["2026-11-16", "2026-11-17", "2026-11-18"]


def test_the_command_lists_by_default_and_deletes_only_with_the_delete_flag(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    today = dt.datetime.now(dt.UTC).date()  # main() reads the real clock, so these sessions are dated from it
    old, newest = ((today - dt.timedelta(days=n)).isoformat() for n in (30, 20))
    archived(tmp_path / "tape", days=(old, newest))
    for k, v in {"QD_MD_DATA_DIR": str(tmp_path), "QD_MD_TAPE_BUCKET": BUCKET}.items():
        monkeypatch.setenv(k, v)
    monkeypatch.delenv("QD_MD_TAPE_RETENTION_DAYS", raising=False)
    monkeypatch.delenv("QD_MD_TAPE_PRUNE_REMOTE_CHECK", raising=False)
    import quantdesk_market_data.__main__ as entry

    monkeypatch.setattr(entry, "SECRETS_DIR", tmp_path / "no-secrets")
    before = tree(tmp_path)
    # the default retention (7 days) and the default bucket check: no R2 credentials, so the deletion is refused
    assert main(["prune", "--delete"]) == 2 and tree(tmp_path) == before
    monkeypatch.setenv("QD_MD_TAPE_RETENTION_DAYS", "1")
    monkeypatch.setenv("QD_MD_TAPE_PRUNE_REMOTE_CHECK", "0")  # main() cannot be handed a bucket: the local proof only
    assert main(["prune"]) == 0 and tree(tmp_path) == before
    assert main(["prune", "--delete"]) == 0 and not (tmp_path / "tape" / old).exists()
    assert (tmp_path / "tape" / newest / MANIFEST).exists()
    with pytest.raises(SystemExit):
        main(["archive", "--delete"])  # the flag belongs to prune alone


def test_the_prune_is_scheduled_once_and_that_job_deletes() -> None:
    jobs = yaml.safe_load((Path(__file__).parents[2] / "jobs.yaml").read_text(encoding="utf-8"))["jobs"]
    runs = [(j["name"], j["args"]) for j in jobs if "prune" in j["name"] or "prune" in j.get("args", [])]
    assert runs == [("tape-prune", ["prune", "--delete"])]


# ---- nothing outside the tape root, nothing through a link ----
def test_a_session_folder_that_is_a_symlink_is_never_entered(tmp_path: Path) -> None:
    root, outside = tmp_path / "tape", tmp_path / "elsewhere"
    archived(root)
    archived(outside, days=("2026-11-10",))  # a real, receipted session somewhere else on the disk
    (root / "2026-11-10").symlink_to(outside / "2026-11-10", target_is_directory=True)
    (root / RECEIPTS / "2026-11-10.json").write_bytes((outside / RECEIPTS / "2026-11-10.json").read_bytes())
    before = tree(outside)
    got = prune(root)
    assert got["2026-11-10"].codes == ["PRUNE_SYMLINK"] and got["2026-11-10"].action == "unproven"
    assert tree(outside) == before and (root / "2026-11-10").is_symlink()


def test_a_symlinked_file_or_a_folder_inside_a_session_keeps_it(tmp_path: Path) -> None:
    root, outside = tmp_path / "tape", tmp_path / "elsewhere"
    archived(root)
    outside.mkdir()
    part = root / OLD / "sip-0001.jsonl.gz"
    target = outside / "sip-0001.jsonl.gz"
    target.write_bytes(part.read_bytes())  # the very bytes the receipt names, but reached through a link
    part.unlink()
    part.symlink_to(target)
    (root / "2026-11-17" / "sub").mkdir()
    got = prune(root)
    assert got[OLD].codes == ["PRUNE_SYMLINK"]
    assert target.exists() and part.is_symlink() and (root / OLD / MANIFEST).exists()
    assert got["2026-11-17"].codes == ["PRUNE_NOT_A_FILE"] and (root / "2026-11-17" / MANIFEST).exists()


@pytest.mark.parametrize(
    "key",
    [
        "tape/2026-11-16/../2026-11-17/sip-0001.jsonl.gz",
        "tape/2026-11-16/../../etc/passwd",
        "/etc/passwd",
        "tape/2026-11-17/sip-0001.jsonl.gz",  # another session's object
        "tape/2026-11-16/sub/sip-0001.jsonl.gz",
        "tape/2026-11-16/",
        "other/2026-11-16/sip-0001.jsonl.gz",
    ],
)
def test_a_receipt_key_that_is_not_exactly_this_sessions_file_is_refused(tmp_path: Path, key: str) -> None:
    archived(tmp_path)
    edit_receipt(tmp_path, lambda d: d["objects"][0].update(key=key))
    before = tree(tmp_path)
    got = prune(tmp_path, delete=False)
    assert got[OLD].codes == ["PRUNE_RECEIPT_UNREADABLE"] and tree(tmp_path) == before


def test_a_working_folder_or_a_tape_root_that_is_a_symlink_refuses_the_whole_run(tmp_path: Path) -> None:
    root, outside = tmp_path / "tape", tmp_path / "elsewhere"
    archived(root)
    outside.mkdir()
    (root / PRUNING).symlink_to(outside, target_is_directory=True)  # where a pruned session would be moved to
    before = tree(tmp_path)
    with pytest.raises(PruneRefused) as e:
        prune(root)
    assert e.value.codes == ("TAPE_ROOT_NOT_A_FOLDER",) and tree(tmp_path) == before
    (root / PRUNING).unlink()
    link = tmp_path / "tape-link"
    link.symlink_to(root, target_is_directory=True)
    with pytest.raises(PruneRefused):
        prune(link)
    with pytest.raises(PruneRefused):
        prune(tmp_path / "nowhere")
    assert tree(root) == {k[5:]: v for k, v in before.items() if k.startswith("tape/") and k != f"tape/{PRUNING}"}


# ---- the deletion ----
def test_a_fully_receipted_session_past_retention_is_deleted_and_its_bytes_are_freed(tmp_path: Path) -> None:
    archived(tmp_path)
    size = sum(p.stat().st_size for p in (tmp_path / OLD).iterdir())
    kept = {d: tree(tmp_path / d) for d in ("2026-11-30",)}
    receipts = {p.name: p.read_bytes() for p in (tmp_path / RECEIPTS).glob("*.json")}
    head = (tmp_path / HEAD).read_bytes()
    out = run(tmp_path, BUCKET, 7, NOW, delete=True)
    got = {v.session: v for v in out.sessions}
    assert got[OLD].action == "deleted" and got[OLD].files == 4 and got[OLD].bytes == size and size > 0
    assert out.deleted_files == 12 and out.deleted_bytes == sum(got[d].bytes for d in DAYS[:3])
    for day in DAYS[:3]:
        assert not (tmp_path / day).exists()  # the folder and every file in it
    assert not list((tmp_path / PRUNING).iterdir())  # nothing is left in the holding folder
    assert kept == {d: tree(tmp_path / d) for d in kept}  # the newest session is untouched
    assert (tmp_path / HEAD).read_bytes() == head
    for name, body in receipts.items():  # every receipt is still there, unchanged
        assert (tmp_path / RECEIPTS / name).read_bytes() == body
    record = json.loads((tmp_path / RECEIPTS / f"{OLD}.pruned.json").read_text())
    assert record["state"] == "pruned" and record["files"] == 4 and record["bytes"] == size
    assert record["bucket"] == BUCKET and record["finished_at"]
    assert record["manifest_sha256"] == json.loads(receipts[f"{OLD}.json"])["manifest_sha256"]


def test_a_second_run_changes_nothing(tmp_path: Path) -> None:
    archived(tmp_path)
    prune(tmp_path)
    after = tree(tmp_path)
    again = run(tmp_path, BUCKET, 7, NOW, delete=True)
    assert tree(tmp_path) == after and again.deleted_files == 0 and not again.unproven
    assert [v.session for v in again.sessions] == ["2026-11-30"]


def test_a_degraded_calendar_mark_is_deleted_only_when_the_receipted_manifest_says_the_same(tmp_path: Path) -> None:
    archived(tmp_path, degraded=True)
    assert (tmp_path / OLD / DEGRADED_MARK).exists()  # written by the recorder, never uploaded: no receipt of its own
    mark = tmp_path / "2026-11-17" / DEGRADED_MARK
    doc = json.loads(mark.read_text())
    doc["window"]["end"] = "2026-11-18T02:00:00+00:00"  # not what the manifest recorded
    mark.write_text(json.dumps(doc))
    got = prune(tmp_path)
    assert got[OLD].action == "deleted" and got[OLD].files == 5 and not (tmp_path / OLD).exists()
    assert got["2026-11-17"].codes == ["PRUNE_MARK_NOT_IN_MANIFEST"] and mark.exists()


def test_a_mark_beside_a_manifest_that_recorded_a_real_calendar_keeps_the_session(tmp_path: Path) -> None:
    archived(tmp_path)  # sealed with calendar: ok
    (tmp_path / OLD / DEGRADED_MARK).write_text(json.dumps({"calendar": "degraded", "window": None}))
    assert prune(tmp_path)[OLD].codes == ["PRUNE_MARK_NOT_IN_MANIFEST"]


# ---- the recorder and the archive after a prune, and after a prune that died half way ----
def test_after_a_prune_the_recorder_and_the_archive_do_nothing_and_the_next_seal_still_chains(tmp_path: Path) -> None:
    store = archived(tmp_path)
    prune(tmp_path)
    after, puts = tree(tmp_path), store.puts
    r = rec(tmp_path)
    assert r.seal_due(NOW) == []  # nothing is sealed again
    assert [p.name for p in sealed(tmp_path)] == ["2026-11-30"]
    assert upload_all(tmp_path, store, BUCKET) == [] and store.puts == puts  # nothing is uploaded again
    assert tree(tmp_path) == after
    r.record("sip", [{"T": "q"}], NOW)
    r.flush()
    m = r.seal("2026-12-01")
    assert m is not None and m["previous_manifest_sha256"] == sha256_file(tmp_path / "2026-11-30" / MANIFEST)


def test_a_prune_that_dies_half_way_leaves_a_record_and_the_next_run_finishes_it(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    store = archived(tmp_path, days=(OLD, "2026-11-30"))
    size = sum(p.stat().st_size for p in (tmp_path / OLD).iterdir())
    real, calls = os.unlink, {"n": 0}

    def dies(path: Any, *a: Any, **k: Any) -> None:
        calls["n"] += not str(path).endswith(".tmp")  # the tape's files, not the record's temporary name
        if calls["n"] == 2 and not str(path).endswith(".tmp"):
            raise OSError("the disk went away")
        real(path, *a, **k)

    monkeypatch.setattr(os, "unlink", dies)
    out = run(tmp_path, BUCKET, 7, NOW, delete=True)
    monkeypatch.setattr(os, "unlink", real)
    assert [(v.action, v.codes) for v in out.unproven] == [("failed", ["PRUNE_DELETE_FAILED", "PRUNE_HELD"])]
    # consistent: the session is out of the tape root in one piece, a record says how far the prune got
    assert not (tmp_path / OLD).exists()
    left = sorted(p.name for p in (tmp_path / PRUNING / OLD).iterdir())
    assert MANIFEST in left and len(left) == 3  # one file gone, the manifest still there
    record = json.loads((tmp_path / RECEIPTS / f"{OLD}.pruned.json").read_text())
    held = sum(p.stat().st_size for p in (tmp_path / PRUNING / OLD).iterdir())
    assert (record["state"], record["reason"]) == ("partial", "PRUNE_DELETE_FAILED")
    assert (record["files"], record["bytes"]) == (1, size - held)  # the one file that was unlinked
    # the recorder and the archive do not see the half-deleted folder
    r, puts = rec(tmp_path), store.puts
    assert r.seal_due(NOW) == [] and [p.name for p in sealed(tmp_path)] == ["2026-11-30"]
    assert upload_all(tmp_path, store, BUCKET) == [] and store.puts == puts
    assert sorted(p.name for p in (tmp_path / PRUNING / OLD).iterdir()) == left
    # the listing shows it; the next deleting run finishes it and closes the record with the whole session's totals
    assert prune(tmp_path, delete=False)[OLD].action == "would_delete" and (tmp_path / PRUNING / OLD).exists()
    done = prune(tmp_path)
    assert done[OLD].action == "deleted" and done[OLD].files == 3
    assert not (tmp_path / PRUNING / OLD).exists()
    record = json.loads((tmp_path / RECEIPTS / f"{OLD}.pruned.json").read_text())
    assert record["state"] == "pruned" and record["files"] == 4 and record["bytes"] == size


def test_what_a_dead_prune_left_is_held_to_the_receipt_again_before_it_is_deleted(tmp_path: Path) -> None:
    archived(tmp_path, days=(OLD, "2026-11-30"))
    (tmp_path / PRUNING).mkdir()
    (tmp_path / OLD).rename(tmp_path / PRUNING / OLD)  # as a run that died right after the move left it
    part = tmp_path / PRUNING / OLD / "sip-0001.jsonl.gz"
    part.write_bytes(b"not what was uploaded")
    before = tree(tmp_path / PRUNING / OLD)
    assert prune(tmp_path, delete=False)[OLD].codes == ["PRUNE_SIZE_MISMATCH"] and (tmp_path / PRUNING / OLD).exists()
    got = prune(tmp_path)
    assert got[OLD].action == "unproven" and got[OLD].codes == ["PRUNE_SIZE_MISMATCH", "PRUNE_HELD"]
    # only a complete, receipted folder goes back to the root: this one stays where it is, untouched
    assert tree(tmp_path / PRUNING / OLD) == before and not (tmp_path / OLD).exists()
    record = record_of(tmp_path)
    assert (record["state"], record["reason"], record["files"], record["bytes"]) == (
        "partial",
        "PRUNE_SIZE_MISMATCH",
        0,
        0,
    )


def test_what_a_dead_prune_left_is_kept_when_the_retention_has_been_raised_since(tmp_path: Path) -> None:
    archived(tmp_path, days=(OLD, "2026-11-30"))
    (tmp_path / PRUNING).mkdir()
    (tmp_path / OLD).rename(tmp_path / PRUNING / OLD)  # moved by a run under a 7-day retention, then it stopped
    before = tree(tmp_path / PRUNING / OLD)
    got = prune(tmp_path, retention=30)  # the owner now keeps 30 days: the session is inside the retention again
    assert got[OLD].action == "unproven" and got[OLD].codes == ["PRUNE_LEFTOVER_IN_RETENTION", "PRUNE_MOVED_BACK"]
    assert tree(tmp_path / OLD) == before and not (tmp_path / PRUNING / OLD).exists()  # whole, and back in the root
    assert record_of(tmp_path)["state"] == "kept"
    assert prune(tmp_path, retention=7)[OLD].action == "deleted" and record_of(tmp_path)["state"] == "pruned"


def test_a_manifest_that_does_not_list_exactly_the_receipted_parts_keeps_the_session(tmp_path: Path) -> None:
    archived(tmp_path)
    man = tmp_path / OLD / MANIFEST
    doc = json.loads(man.read_text())
    doc["parts"] = [p for p in doc["parts"] if p["file"] != "sip-0002.jsonl.gz"]  # one receipted part not listed
    man.write_text(json.dumps(doc))

    def follow(d: dict[str, Any]) -> None:  # the receipt agrees with the rewritten manifest byte for byte
        entry = next(o for o in d["objects"] if o["key"].endswith(MANIFEST))
        entry["sha256"], entry["bytes"] = sha256_file(man), man.stat().st_size
        d["manifest_sha256"] = entry["sha256"]

    edit_receipt(tmp_path, follow)
    before = tree(tmp_path / OLD)
    assert prune(tmp_path)[OLD].codes == ["PRUNE_MANIFEST_MISMATCH"] and tree(tmp_path / OLD) == before


# ---- the exit code and the log ----
def test_the_exit_code_says_when_a_session_past_retention_could_not_be_proven(tmp_path: Path) -> None:
    store = archived(tmp_path / "tape")
    s = Settings(data_dir=tmp_path, tape_bucket=BUCKET, tape_retention_days="7")
    receipt(tmp_path / "tape").unlink()
    assert _prune(s, False, NOW) == 1 and _prune(s, True, NOW, store=store) == 1  # listed or deleting: it says so
    assert (tmp_path / "tape" / OLD / MANIFEST).exists() and not (tmp_path / "tape" / "2026-11-17").exists()


def test_each_session_gets_one_log_line_of_counts_and_bytes_and_no_file_name(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    store = archived(tmp_path / "tape")
    receipt(tmp_path / "tape", "2026-11-18").unlink()
    seen: list[logging.LogRecord] = []

    class Keep(logging.Handler):
        def emit(self, record: logging.LogRecord) -> None:
            seen.append(record)

    real_setup = logs.setup

    def setup_and_keep(level: int = logging.INFO) -> logging.Logger:
        log = real_setup(level)
        log.addHandler(Keep())
        return log

    monkeypatch.setattr(logs, "setup", setup_and_keep)
    assert _prune(Settings(data_dir=tmp_path, tape_bucket=BUCKET, tape_retention_days="7"), True, NOW, store=store) == 1
    lines = [json.loads(JsonFormatter().format(r)) for r in seen]
    per = {x["session"]: x for x in lines if x["event"] == "tape prune session"}
    assert set(per) == set(DAYS)  # one line per session, kept or deleted
    assert len([x for x in lines if x["event"] == "tape prune session"]) == len(DAYS)
    assert per[OLD]["action"] == "deleted" and per[OLD]["files"] == 4 and per[OLD]["bytes"] > 0
    assert per["2026-11-18"]["action"] == "unproven" and per["2026-11-18"]["codes"] == "PRUNE_NO_VERIFIED_RECEIPT"
    assert per["2026-11-30"]["codes"] == "PRUNE_MOST_RECENT_SESSION"
    total = next(x for x in lines if x["event"] == "tape prune")
    assert total["mode"] == "delete" and total["deleted_sessions"] == 2 and total["unproven_sessions"] == 1
    assert total["deleted_bytes"] == per[OLD]["bytes"] + per["2026-11-17"]["bytes"] and total["retention_days"] == 7
    text = json.dumps(lines)
    assert "jsonl" not in text and "manifest" not in text and str(tmp_path) not in text and "qd-md" not in text


# ---- review follow-ups ----
THREE = ("2026-11-16", "2026-11-17", "2026-11-18")


def record_of(root: Path, day: str = OLD) -> dict[str, Any]:
    doc: dict[str, Any] = json.loads((root / RECEIPTS / f"{day}.pruned.json").read_text())
    return doc


def write_record(root: Path, state: str, day: str = OLD) -> Path:
    p = root / RECEIPTS / f"{day}.pruned.json"
    p.write_text(json.dumps({"session": day, "state": state, "files": 4, "bytes": 99, "started_at": "x"}))
    return p


@pytest.mark.parametrize("kind", ["link to a session in the root", "link to a sealed folder outside", "a plain file"])
def test_a_date_named_symlink_or_file_in_the_root_does_not_remove_the_newest_sealed_protection(
    tmp_path: Path, kind: str
) -> None:
    root = tmp_path / "tape"
    archived(root, days=THREE)
    if kind == "link to a session in the root":
        (root / "2026-11-20").symlink_to("2026-11-16", target_is_directory=True)
    elif kind == "link to a sealed folder outside":
        archived(tmp_path / "elsewhere", days=("2026-11-10",))
        (root / "2026-11-20").symlink_to(tmp_path / "elsewhere" / "2026-11-10", target_is_directory=True)
    else:
        (root / "2026-11-20").write_text("not a session")
    got = prune(root)
    assert got["2026-11-18"].codes == ["PRUNE_MOST_RECENT_SESSION"]  # still the newest real, sealed session
    assert (root / "2026-11-18" / MANIFEST).exists()
    assert [s for s, v in got.items() if v.action == "deleted"] == ["2026-11-16", "2026-11-17"]
    assert got["2026-11-20"].action == "unproven"


def test_a_prune_refuses_while_another_run_holds_the_tape_lock(tmp_path: Path) -> None:
    import fcntl

    archived(tmp_path / "tape")
    fd = os.open(tmp_path / "tape" / "tape.lock", os.O_CREAT | os.O_RDWR, 0o600)
    fcntl.flock(fd, fcntl.LOCK_EX)  # another prune, or the archive job, is running
    try:
        before = tree(tmp_path)
        with pytest.raises(PruneRefused) as e:
            prune(tmp_path / "tape")
        assert e.value.codes == ("TAPE_LOCKED",)
        s = Settings(data_dir=tmp_path, tape_bucket=BUCKET, tape_retention_days="7")
        assert _prune(s, True, NOW) == 2 and tree(tmp_path) == before
    finally:
        os.close(fd)
    assert prune(tmp_path / "tape")[OLD].action == "deleted"  # the lock is free again: the run goes ahead


def test_the_archive_job_refuses_while_a_prune_holds_the_tape_lock(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import fcntl

    from quantdesk_market_data.__main__ import _archive

    monkeypatch.setattr(time, "sleep", lambda s: None)
    r = rec(tmp_path / "tape")
    r.record("sip", [{"T": "q"}], at(OLD))
    r.flush()
    store = MemoryStore()
    fd = os.open(tmp_path / "tape" / "tape.lock", os.O_CREAT | os.O_RDWR, 0o600)
    fcntl.flock(fd, fcntl.LOCK_EX)
    try:
        assert _archive(Settings(data_dir=tmp_path, tape_bucket=BUCKET), tmp_path / "x", store) == 2
        assert store.puts == 0 and not (tmp_path / "tape" / OLD / MANIFEST).exists()  # nothing sealed, nothing sent
    finally:
        os.close(fd)
    assert _archive(Settings(data_dir=tmp_path, tape_bucket=BUCKET), tmp_path / "x", store) == 0 and store.puts > 0


def test_a_session_that_vanishes_during_the_archive_run_is_skipped_and_the_rest_are_uploaded(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import quantdesk_market_data.archive as archive_mod

    r = rec(tmp_path)
    for day in ("2026-11-17", "2026-11-18"):
        r.record("sip", [{"T": "q"}], at(day))
        r.flush()
        r.seal(day)
    real = archive_mod.sealed
    monkeypatch.setattr(archive_mod, "sealed", lambda root: [root / "2026-11-16", *real(root)])  # listed, then gone
    store = MemoryStore()
    out = upload_all(tmp_path, store, BUCKET)
    assert [(x["session"], x["verified"], x.get("skipped", False)) for x in out] == [
        ("2026-11-16", False, True),
        ("2026-11-17", True, False),
        ("2026-11-18", True, False),
    ]


def test_a_rename_that_fails_leaves_the_session_whole_and_the_record_does_not_say_pruning(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import errno

    archived(tmp_path, days=(OLD, "2026-11-30"))
    before = tree(tmp_path / OLD)
    real = os.rename

    def refuses(src: Any, dst: Any, **k: Any) -> None:
        if k.get("dst_dir_fd") is not None:
            raise OSError(errno.EXDEV, "another device")
        real(src, dst, **k)

    monkeypatch.setattr(os, "rename", refuses)
    out = run(tmp_path, BUCKET, 7, NOW, delete=True)
    monkeypatch.setattr(os, "rename", real)
    v = next(x for x in out.sessions if x.session == OLD)
    assert v.action == "failed" and v.codes == ["PRUNE_DELETE_FAILED"] and v.line()["errno"] == "EXDEV"
    assert tree(tmp_path / OLD) == before and not (tmp_path / PRUNING / OLD).exists()
    assert record_of(tmp_path)["state"] == "kept" and record_of(tmp_path)["reason"] == "PRUNE_DELETE_FAILED"


def test_a_stale_pruning_record_is_reconciled_to_what_is_on_disk(tmp_path: Path) -> None:
    archived(tmp_path)
    write_record(tmp_path, "pruning", "2026-11-30")  # says a prune is under way; the session sits whole in the root
    write_record(tmp_path, "pruning", "2026-11-10")  # says the same; the session is nowhere: it was deleted
    prune(tmp_path)
    kept = record_of(tmp_path, "2026-11-30")
    assert (
        kept["state"] == "kept"
        and kept["reason"] == "PRUNE_NOT_MOVED"
        and (tmp_path / "2026-11-30" / MANIFEST).exists()
    )
    gone = record_of(tmp_path, "2026-11-10")
    assert gone["state"] == "pruned" and gone["files"] == 4 and gone["finished_at"]


def test_a_pruned_record_is_never_overwritten(tmp_path: Path) -> None:
    archived(tmp_path)
    p = write_record(tmp_path, "pruned")  # the audit trail says this session was pruned; a folder of that name exists
    body, before = p.read_bytes(), tree(tmp_path / OLD)
    got = prune(tmp_path)
    assert got[OLD].action == "unproven" and got[OLD].codes == ["PRUNE_RECORD_SAYS_PRUNED"]
    assert p.read_bytes() == body and tree(tmp_path / OLD) == before


def test_a_session_that_is_both_in_the_root_and_in_the_holding_folder_is_refused(tmp_path: Path) -> None:
    archived(tmp_path)
    archived(tmp_path / "copy", days=(OLD,))
    (tmp_path / PRUNING).mkdir()
    (tmp_path / "copy" / OLD).rename(tmp_path / PRUNING / OLD)
    before = (tree(tmp_path / OLD), tree(tmp_path / PRUNING))
    got = run(tmp_path, BUCKET, 7, NOW, delete=True)
    both = [v for v in got.sessions if v.session == OLD]
    assert len(both) == 2 and all(v.action == "unproven" and v.codes == ["PRUNE_IN_TWO_PLACES"] for v in both)
    assert (tree(tmp_path / OLD), tree(tmp_path / PRUNING)) == before


def test_a_holding_folder_on_another_device_refuses_the_whole_run(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import quantdesk_market_data.prune as prune_mod

    archived(tmp_path)
    (tmp_path / PRUNING).mkdir()
    before = tree(tmp_path)
    devices = iter(range(1, 100))
    monkeypatch.setattr(prune_mod, "_device", lambda fd: next(devices))  # every folder on a device of its own
    with pytest.raises(PruneRefused) as e:
        prune(tmp_path)
    assert e.value.codes == ("TAPE_PRUNING_OTHER_DEVICE",)
    assert {k: v for k, v in tree(tmp_path).items() if k != "tape.lock"} == before


def test_a_file_that_appears_while_a_session_is_being_pruned_strands_nothing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    archived(tmp_path, days=(OLD, "2026-11-30"))
    before = tree(tmp_path / OLD)
    real, done = os.rename, {"n": 0}

    def late_part(src: Any, dst: Any, **k: Any) -> None:
        if k.get("dst_dir_fd") is not None and not done["n"]:
            done["n"] = 1
            (tmp_path / OLD / "sip-0009.jsonl.gz").write_bytes(b"late")  # after the check, before the move
        real(src, dst, **k)

    monkeypatch.setattr(os, "rename", late_part)
    got = prune(tmp_path)
    monkeypatch.setattr(os, "rename", real)
    assert got[OLD].action == "unproven" and got[OLD].codes == ["PRUNE_CHANGED_DURING_PRUNE", "PRUNE_HELD"]
    held = {**before, "sip-0009.jsonl.gz": b"late"}
    assert tree(tmp_path / PRUNING / OLD) == held and not (tmp_path / OLD).exists()  # held, nothing unlinked
    record = record_of(tmp_path)
    assert (record["state"], record["reason"], record["files"]) == ("partial", "PRUNE_CHANGED_DURING_PRUNE", 0)
    again = prune(tmp_path)  # the next run holds it to the receipt: a file no receipt covers is never deleted
    assert again[OLD].codes == ["PRUNE_FILE_WITHOUT_RECEIPT", "PRUNE_HELD"] and tree(tmp_path / PRUNING / OLD) == held
    (tmp_path / PRUNING / OLD / "sip-0009.jsonl.gz").unlink()  # the owner takes the file away
    assert prune(tmp_path, retention=30)[OLD].codes == ["PRUNE_LEFTOVER_IN_RETENTION", "PRUNE_MOVED_BACK"]
    assert tree(tmp_path / OLD) == before and record_of(tmp_path)["state"] == "kept"  # complete and receipted: back


def test_the_manifest_is_never_unlinked_while_another_file_remains(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from quantdesk_market_data.p2_report import _tape

    archived(tmp_path, days=(OLD, "2026-11-30"))
    whole = sum(p.stat().st_size for p in (tmp_path / OLD).iterdir())
    parts = sum(p.stat().st_size for p in (tmp_path / OLD).glob("*.jsonl.gz"))
    real, done = os.unlink, {"n": 0}

    def late_part(path: Any, *a: Any, **k: Any) -> None:
        if not done["n"] and not str(path).endswith(".tmp"):  # at the first of the tape's files
            done["n"] = 1
            (tmp_path / PRUNING / OLD / "sip-0009.jsonl.gz").write_bytes(b"late")  # after the second check
        real(path, *a, **k)

    monkeypatch.setattr(os, "unlink", late_part)
    got = prune(tmp_path)
    monkeypatch.setattr(os, "unlink", real)
    assert got[OLD].action == "failed" and "PRUNE_CHANGED_DURING_PRUNE" in got[OLD].codes
    # what is left (the manifest and the late file) is NOT put back in the root as if it were a session
    assert sorted(p.name for p in (tmp_path / PRUNING / OLD).iterdir()) == [MANIFEST, "sip-0009.jsonl.gz"]
    assert not (tmp_path / OLD).exists() and "PRUNE_HELD" in got[OLD].codes
    record = record_of(tmp_path)  # the record says partial, with what was really unlinked: the three parts
    assert (record["state"], record["reason"]) == ("partial", "PRUNE_CHANGED_DURING_PRUNE")
    assert (record["files"], record["bytes"]) == (3, parts)
    assert _tape(tmp_path, OLD) == [
        f"tape session={OLD} present=no partial=yes unlinked_files=3 unlinked_bytes={parts}"
    ]
    assert rec(tmp_path).seal_due(NOW) == []
    again = prune(tmp_path)  # a later run may finish it only under the receipt: the late file has none
    assert again[OLD].action == "unproven" and again[OLD].codes == ["PRUNE_FILE_WITHOUT_RECEIPT", "PRUNE_HELD"]
    assert (tmp_path / PRUNING / OLD / "sip-0009.jsonl.gz").read_bytes() == b"late"  # never deleted without a receipt
    assert (record_of(tmp_path)["state"], record_of(tmp_path)["files"]) == ("partial", 3)
    (tmp_path / PRUNING / OLD / "sip-0009.jsonl.gz").unlink()  # the owner takes it away: the rest is receipted
    assert prune(tmp_path)[OLD].action == "deleted" and not (tmp_path / PRUNING / OLD).exists()
    record = record_of(tmp_path)
    assert (record["state"], record["files"], record["bytes"]) == ("pruned", 4, whole)


def test_the_record_write_does_not_follow_a_planted_symlink(tmp_path: Path) -> None:
    root, outside = tmp_path / "tape", tmp_path / "elsewhere"
    archived(root)
    outside.mkdir()
    victim = outside / "victim"
    victim.write_text("untouched")
    (root / RECEIPTS / f"{OLD}.pruned.json.tmp").symlink_to(victim)
    (root / RECEIPTS / "2026-11-17.pruned.json").symlink_to(victim)
    got = prune(root)
    assert victim.read_text() == "untouched"
    assert got[OLD].action == "deleted" and record_of(root)["state"] == "pruned"
    assert got["2026-11-17"].action == "deleted" and not (root / RECEIPTS / "2026-11-17.pruned.json").is_symlink()


@pytest.mark.parametrize("raw", ["1000000", "9" * 5000, " 7 ", "007", "3651", "+7", "7\n"])
def test_prune_refuses_a_retention_that_is_out_of_range_padded_or_not_plain_digits(tmp_path: Path, raw: str) -> None:
    archived(tmp_path / "tape")
    before = tree(tmp_path)
    with pytest.raises(PruneRefused) as e:
        retention_days(raw)
    assert e.value.codes == ("TAPE_RETENTION_INVALID",)
    s = Settings(data_dir=tmp_path, tape_bucket=BUCKET, tape_retention_days=raw)
    assert _prune(s, True, NOW) == 2 and tree(tmp_path) == before
    with pytest.raises(PruneRefused):
        run(tmp_path / "tape", BUCKET, 3651, NOW, delete=True)
    assert retention_days("1") == 1 and retention_days("3650") == 3650


def test_a_manifest_whose_part_entry_is_not_a_plain_name_keeps_the_session(tmp_path: Path) -> None:
    archived(tmp_path)
    man = tmp_path / OLD / MANIFEST
    doc = json.loads(man.read_text())
    doc["parts"][0]["file"] = ["sip-0001.jsonl.gz"]  # not a string
    man.write_text(json.dumps(doc))

    def follow(d: dict[str, Any]) -> None:
        entry = next(o for o in d["objects"] if o["key"].endswith(MANIFEST))
        entry["sha256"], entry["bytes"] = sha256_file(man), man.stat().st_size
        d["manifest_sha256"] = entry["sha256"]

    edit_receipt(tmp_path, follow)
    assert prune(tmp_path)[OLD].codes == ["PRUNE_MANIFEST_MISMATCH"] and man.exists()


def test_a_session_is_pruned_only_when_it_closed_strictly_more_than_the_retention_ago(tmp_path: Path) -> None:
    archived(tmp_path)
    exactly = dt.datetime(2026, 11, 23, 22, 0, tzinfo=dt.UTC)  # 7 days to the second after 11-16's 17:00 close
    assert prune(tmp_path, 7, now=exactly)[OLD].codes == ["PRUNE_WITHIN_RETENTION"] and (tmp_path / OLD).exists()
    assert prune(tmp_path, 7, now=exactly + dt.timedelta(seconds=1))[OLD].action == "deleted"


def test_no_read_goes_through_a_symlink(tmp_path: Path) -> None:
    import quantdesk_market_data.prune as prune_mod

    (tmp_path / "real").mkdir()
    (tmp_path / "real" / "f").write_text("{}")
    (tmp_path / "link").symlink_to(tmp_path / "real", target_is_directory=True)
    (tmp_path / "flink").symlink_to(tmp_path / "real" / "f")
    fd = os.open(tmp_path, os.O_RDONLY)
    try:
        assert prune_mod._open_dir("link", fd) is None and prune_mod._read("flink", fd) is None
        assert prune_mod._sha_and_size("flink", fd) is None and prune_mod._json("flink", fd) is None
        real = prune_mod._open_dir("real", fd)
        assert real is not None and prune_mod._json("f", real) == {}
        os.close(real)
    finally:
        os.close(fd)


def test_a_calendar_mark_with_any_other_key_keeps_the_session(tmp_path: Path) -> None:
    archived(tmp_path, degraded=True)
    mark = tmp_path / OLD / DEGRADED_MARK
    mark.write_text(json.dumps({**json.loads(mark.read_text()), "note": "extra"}))
    assert prune(tmp_path)[OLD].codes == ["PRUNE_MARK_NOT_IN_MANIFEST"] and mark.exists()


def test_a_session_whose_successor_is_not_sealed_is_kept_so_the_chain_keeps_its_link(tmp_path: Path) -> None:
    archived(tmp_path)  # 11-16, 11-17, 11-18, 11-30: sealed and receipted
    (tmp_path / "2026-11-17" / MANIFEST).unlink()  # an older folder that is not sealed, newer ones are
    got = prune(tmp_path)
    assert got[OLD].codes == ["PRUNE_SUCCESSOR_NOT_SEALED"] and (tmp_path / OLD / MANIFEST).exists()
    assert got["2026-11-18"].action == "deleted"  # its successor (11-30) is sealed
    m = rec(tmp_path).seal("2026-11-17")
    assert m is not None and m["previous_manifest_sha256"] == sha256_file(tmp_path / OLD / MANIFEST)


def test_the_p2_report_says_a_pruned_day_was_pruned(tmp_path: Path) -> None:
    from quantdesk_market_data.p2_report import _tape

    archived(tmp_path / "tape")
    prune(tmp_path / "tape")
    assert _tape(tmp_path / "tape", OLD) == [
        f"tape session={OLD} present=no pruned=yes files=4 bytes={record_of(tmp_path / 'tape')['bytes']}"
    ]
    assert _tape(tmp_path / "tape", "2026-11-01") == ["tape session=2026-11-01 present=no"]


def test_a_record_temporary_name_planted_again_as_a_link_is_refused_not_written_through(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root, victim = tmp_path / "tape", tmp_path / "victim"
    archived(root, days=(OLD, "2026-11-30"))
    victim.write_text("untouched")
    before, real = tree(root / OLD), os.unlink

    def plants(path: Any, *a: Any, **k: Any) -> None:
        if str(path).endswith(".pruned.json.tmp"):  # the name is cleared, and a link is put there at once
            if (root / RECEIPTS / str(path)).is_symlink():
                real(root / RECEIPTS / str(path))
            os.symlink(victim, root / RECEIPTS / str(path))
            return
        real(path, *a, **k)

    monkeypatch.setattr(os, "unlink", plants)
    got = prune(root)
    monkeypatch.setattr(os, "unlink", real)
    assert victim.read_text() == "untouched"
    assert got[OLD].action == "failed" and got[OLD].line()["errno"] == "EEXIST" and tree(root / OLD) == before


# ---- second review: what is held under pruning/, the lock file, the archive loop ----
def crash_mid_unlink(root: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A deleting run that stops at the second of the session's files: the manifest and two of three parts are left
    under pruning/."""
    real, calls = os.unlink, {"n": 0}

    def dies(path: Any, *a: Any, **k: Any) -> None:
        calls["n"] += not str(path).endswith(".tmp")
        if calls["n"] == 2 and not str(path).endswith(".tmp"):
            raise OSError("the disk went away")
        real(path, *a, **k)

    monkeypatch.setattr(os, "unlink", dies)
    run(root, BUCKET, 7, NOW, delete=True)
    monkeypatch.setattr(os, "unlink", real)


def test_a_half_deleted_leftover_is_never_moved_back_and_is_finished_once_it_is_past_retention_again(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    archived(tmp_path, days=(OLD, "2026-11-30"))
    whole = sum(p.stat().st_size for p in (tmp_path / OLD).iterdir())
    crash_mid_unlink(tmp_path, monkeypatch)
    left = tree(tmp_path / PRUNING / OLD)
    assert MANIFEST in left and len(left) == 3
    gone = whole - sum(len(b) for b in left.values())
    got = prune(tmp_path, retention=30)  # the owner now keeps 30 days
    assert got[OLD].action == "unproven" and got[OLD].codes == ["PRUNE_LEFTOVER_IN_RETENTION", "PRUNE_HELD"]
    assert not (tmp_path / OLD).exists() and tree(tmp_path / PRUNING / OLD) == left  # not in the root, not touched
    record = record_of(tmp_path)
    assert (record["state"], record["reason"]) == ("partial", "PRUNE_LEFTOVER_IN_RETENTION")
    assert (record["files"], record["bytes"]) == (1, gone)  # what was unlinked, not what the session held
    assert prune(tmp_path, retention=30)[OLD].codes == ["PRUNE_LEFTOVER_IN_RETENTION", "PRUNE_HELD"]  # and again
    done = prune(tmp_path, retention=7)  # past retention again: the same receipt check, then it is finished
    assert done[OLD].action == "deleted" and not (tmp_path / PRUNING / OLD).exists()
    record = record_of(tmp_path)
    assert (record["state"], record["files"], record["bytes"]) == ("pruned", 4, whole)


@pytest.mark.parametrize("how", ["cannot be opened", "cannot be listed"])
def test_a_holding_folder_that_cannot_be_opened_or_listed_refuses_the_whole_run(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, how: str
) -> None:
    import quantdesk_market_data.prune as prune_mod

    archived(tmp_path)
    (tmp_path / PRUNING).mkdir()
    (tmp_path / OLD).rename(tmp_path / PRUNING / OLD)  # a run moved it and stopped; its record says pruning
    write_record(tmp_path, "pruning")
    before = tree(tmp_path)
    inode = (tmp_path / PRUNING).stat().st_ino
    if how == "cannot be opened":
        real_open = prune_mod._open_dir
        monkeypatch.setattr(prune_mod, "_open_dir", lambda name, fd: None if name == PRUNING else real_open(name, fd))
    else:
        real_names = prune_mod._names

        def names(fd: int) -> list[str]:
            if os.fstat(fd).st_ino == inode:
                raise PermissionError(13, "no")
            return real_names(fd)

        monkeypatch.setattr(prune_mod, "_names", names)
    for delete in (True, False):
        with pytest.raises(PruneRefused) as e:
            prune(tmp_path, delete=delete)
        assert e.value.codes == ("TAPE_PRUNING_UNREADABLE",)
    assert tree(tmp_path) == before and record_of(tmp_path)["state"] == "pruning"  # nothing is called pruned


def ctx_for(root: Path) -> Any:
    """The run's context on a tape root, the way `run` builds it, for the guards no ordinary run can reach."""
    from quantdesk_market_data.prune import _Run

    (root / PRUNING).mkdir(exist_ok=True)
    return _Run(
        root_fd=os.open(root, os.O_RDONLY),
        pruning_fd=os.open(root / PRUNING, os.O_RDONLY),
        receipts_fd=os.open(root / RECEIPTS, os.O_RDONLY),
        bucket=BUCKET,
        stamp="2026-12-01T15:00:00+00:00",
        cutoff=NOW - dt.timedelta(days=7),
        delete=True,
    )


def test_a_folder_without_its_manifest_is_never_moved_back_to_the_root(tmp_path: Path) -> None:
    archived(tmp_path)
    ctx = ctx_for(tmp_path)
    (tmp_path / OLD).rename(tmp_path / PRUNING / OLD)
    fd = os.open(tmp_path / PRUNING / OLD, os.O_RDONLY)
    (tmp_path / PRUNING / OLD / MANIFEST).rename(tmp_path / "manifest.aside")
    assert ctx.move_back(OLD, fd) is False and not (tmp_path / OLD).exists()  # the recorder would seal it again
    (tmp_path / PRUNING / OLD / MANIFEST).symlink_to(tmp_path / "manifest.aside")  # a link is not a manifest
    assert ctx.move_back(OLD, fd) is False and not (tmp_path / OLD).exists()
    (tmp_path / PRUNING / OLD / MANIFEST).unlink()
    (tmp_path / "manifest.aside").rename(tmp_path / PRUNING / OLD / MANIFEST)
    assert ctx.move_back(OLD, fd) is True and (tmp_path / OLD / MANIFEST).is_file()  # with it, it goes


@pytest.mark.parametrize("taken_by", ["a folder", "an empty folder", "a file", "a link"])
def test_a_folder_is_never_moved_back_over_a_name_that_is_taken_in_the_root(tmp_path: Path, taken_by: str) -> None:
    archived(tmp_path)
    ctx = ctx_for(tmp_path)
    (tmp_path / OLD).rename(tmp_path / PRUNING / OLD)
    fd = os.open(tmp_path / PRUNING / OLD, os.O_RDONLY)
    if taken_by == "a folder":
        (tmp_path / OLD).mkdir()
        (tmp_path / OLD / "sip-0001.jsonl.gz").write_bytes(b"new")
    elif taken_by == "an empty folder":  # a rename would replace an empty folder without a word
        (tmp_path / OLD).mkdir()
    elif taken_by == "a file":
        (tmp_path / OLD).write_bytes(b"x")
    else:
        (tmp_path / OLD).symlink_to(tmp_path / "2026-11-17")
    before = tree(tmp_path)
    assert ctx.move_back(OLD, fd) is False and tree(tmp_path) == before


@pytest.mark.parametrize("manifest", ["a folder", "a link to a real manifest", "a link to nothing"])
def test_a_manifest_that_is_not_a_regular_file_does_not_make_a_session_sealed(tmp_path: Path, manifest: str) -> None:
    from quantdesk_market_data.prune import _sealed

    archived(tmp_path)
    fd = os.open(tmp_path, os.O_RDONLY)
    assert _sealed(OLD, fd) is True
    m = tmp_path / OLD / MANIFEST
    m.rename(tmp_path / "manifest.aside")
    assert _sealed(OLD, fd) is False
    if manifest == "a folder":
        m.mkdir()
    elif manifest == "a link to a real manifest":
        m.symlink_to(tmp_path / "manifest.aside")
    else:
        m.symlink_to(tmp_path / "nothing")
    assert _sealed(OLD, fd) is False
    assert prune(tmp_path, delete=False)[OLD].action == "unproven"  # and the session is not deleted


def test_the_lock_file_is_made_readable_by_every_user_whatever_the_umask(tmp_path: Path) -> None:
    archived(tmp_path)
    old = os.umask(0o077)
    try:
        prune(tmp_path)
    finally:
        os.umask(old)
    assert (tmp_path / "tape.lock").stat().st_mode & 0o777 == 0o644  # another user's run can open it, none can write


@pytest.mark.skipif(os.geteuid() == 0, reason="root opens any file: the refusal cannot be shown")
def test_a_lock_file_this_user_can_only_read_still_locks(tmp_path: Path) -> None:
    """What the archive job meets after a prune was run once by another user: a lock file it does not own and cannot
    write. The lock needs no write access."""
    import fcntl

    from quantdesk_market_data.errors import TapeLocked
    from quantdesk_market_data.tapelock import tape_lock

    archived(tmp_path)
    (tmp_path / "tape.lock").write_bytes(b"")
    (tmp_path / "tape.lock").chmod(0o444)
    with tape_lock(tmp_path):
        other = os.open(tmp_path / "tape.lock", os.O_RDONLY)
        try:
            with pytest.raises(BlockingIOError):
                fcntl.flock(other, fcntl.LOCK_EX | fcntl.LOCK_NB)  # it is really held
        finally:
            os.close(other)
        with pytest.raises(TapeLocked) as e, tape_lock(tmp_path):
            pass
        assert e.value.codes == ("TAPE_LOCKED",)
    assert prune(tmp_path)[OLD].action == "deleted"


def test_a_lock_error_that_is_not_a_held_lock_has_a_code_of_its_own(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import errno
    import fcntl

    archived(tmp_path)

    def no_locks(fd: int, op: int) -> None:
        raise OSError(errno.ENOLCK, "no locks available")

    monkeypatch.setattr(fcntl, "flock", no_locks)
    before = tree(tmp_path)
    with pytest.raises(PruneRefused) as e:
        prune(tmp_path)
    assert e.value.codes == ("TAPE_LOCK_FAILED",) and tree(tmp_path) == before  # not TAPE_LOCKED: nobody holds it


def lock_open_fails(monkeypatch: pytest.MonkeyPatch, code: int) -> None:
    real = os.open

    def refuse(path: Any, *a: Any, **k: Any) -> int:
        if str(path).endswith("tape.lock"):
            raise OSError(code, "the lock file cannot be opened")
        return real(path, *a, **k)

    monkeypatch.setattr(os, "open", refuse)


def test_on_a_read_only_tape_root_the_archive_job_runs_without_the_lock_and_the_prune_refuses(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import errno

    from quantdesk_market_data.__main__ import _archive

    monkeypatch.setattr(time, "sleep", lambda s: None)
    store = archived(tmp_path / "tape")  # everything sealed and receipted: the archive job has nothing to do
    s = Settings(data_dir=tmp_path, tape_bucket=BUCKET, tape_retention_days="7")
    lock_open_fails(monkeypatch, errno.EROFS)  # the root is read-only: no lock file can be created, and no prune run
    puts = store.puts
    assert _archive(s, tmp_path / "x", store) == 0 and store.puts == puts  # as it answered before there was a lock
    with pytest.raises(PruneRefused) as e:
        prune(tmp_path / "tape")
    assert e.value.codes == ("TAPE_LOCK_UNAVAILABLE",)


def test_a_lock_file_that_cannot_be_opened_for_any_other_reason_stops_the_archive_job(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import errno

    from quantdesk_market_data.__main__ import _archive

    store = archived(tmp_path / "tape")
    lock_open_fails(monkeypatch, errno.EACCES)  # not ours to open, on a root others can still write: a prune may run
    assert _archive(Settings(data_dir=tmp_path, tape_bucket=BUCKET), tmp_path / "x", store) == 2


def test_an_error_that_is_not_a_missing_folder_is_not_reported_as_a_vanished_session(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import quantdesk_market_data.archive as archive_mod

    r = rec(tmp_path)
    r.record("sip", [{"T": "q"}], at(OLD))
    r.flush()
    r.seal(OLD)

    def unreadable(folder: Path, bucket: str) -> bool:
        raise PermissionError(13, "the receipt cannot be read")

    monkeypatch.setattr(archive_mod, "receipt_ok", unreadable)
    with pytest.raises(PermissionError):  # as before there was a skip: the run fails, nothing is called skipped
        upload_all(tmp_path, MemoryStore(), BUCKET)
    for gone in (FileNotFoundError(2, "gone"), NotADirectoryError(20, "not a folder")):

        def vanished(folder: Path, bucket: str, e: OSError = gone) -> bool:
            raise e

        monkeypatch.setattr(archive_mod, "receipt_ok", vanished)
        assert [x.get("skipped") for x in upload_all(tmp_path, MemoryStore(), BUCKET)] == [True]


# ---- a partial record never outlives its folder ----
def test_a_partial_record_whose_folder_is_gone_is_closed_by_the_next_run(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import quantdesk_market_data.prune as prune_mod

    archived(tmp_path, days=(OLD, "2026-11-30"))
    whole = sum(p.stat().st_size for p in (tmp_path / OLD).iterdir())
    real, failed = prune_mod._write_record, {"n": 0}

    def once(fd: int, session: str, doc: dict[str, Any]) -> None:
        if doc["state"] == "pruned" and not failed["n"]:
            failed["n"] = 1
            raise OSError(28, "no space for the closing record")
        real(fd, session, doc)

    monkeypatch.setattr(prune_mod, "_write_record", once)
    got = prune(tmp_path)  # every file unlinked and the folder removed; only the closing record could not be written
    assert got[OLD].action == "failed" and not (tmp_path / OLD).exists() and not (tmp_path / PRUNING / OLD).exists()
    assert (record_of(tmp_path)["state"], record_of(tmp_path)["files"]) == ("partial", 4)
    assert OLD not in prune(tmp_path)  # the next deleting run finds no folder anywhere and closes the record
    record = record_of(tmp_path)
    assert (record["state"], record["files"], record["bytes"]) == ("pruned", 4, whole)
    assert record["reason"] == "PRUNE_CLOSED_BY_RECONCILE"  # closed from the record, not by the run that unlinked


def test_a_held_folder_removed_by_hand_closes_its_record_with_the_counts_it_had(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import shutil

    from quantdesk_market_data.p2_report import _tape

    archived(tmp_path, days=(OLD, "2026-11-30"))
    crash_mid_unlink(tmp_path, monkeypatch)
    before = record_of(tmp_path)
    assert (before["state"], before["files"]) == ("partial", 1)
    prune(tmp_path, delete=False)  # a listing closes nothing
    assert record_of(tmp_path) == before
    shutil.rmtree(tmp_path / PRUNING / OLD)  # the owner removes what was held
    prune(tmp_path)
    record = record_of(tmp_path)
    assert (record["state"], record["reason"]) == ("pruned", "PRUNE_CLOSED_BY_RECONCILE")
    assert (record["files"], record["bytes"]) == (1, before["bytes"])  # what the prune unlinked: no total is claimed
    assert record["started_at"] == before["started_at"]
    assert _tape(tmp_path, OLD) == [f"tape session={OLD} present=no pruned=yes files=1 bytes={before['bytes']}"]


@pytest.mark.parametrize("where", ["held under pruning/", "back in the root"])
def test_a_partial_record_whose_folder_is_still_on_disk_is_not_closed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, where: str
) -> None:
    archived(tmp_path, days=(OLD, "2026-11-30"))
    crash_mid_unlink(tmp_path, monkeypatch)
    if where == "back in the root":
        (tmp_path / PRUNING / OLD).rename(tmp_path / OLD)  # moved by hand, with a part missing
    prune(tmp_path, retention=30)
    assert record_of(tmp_path)["state"] == "partial"


def test_the_p2_report_tells_a_held_whole_session_from_a_partial_one(tmp_path: Path) -> None:
    from quantdesk_market_data.p2_report import _tape

    archived(tmp_path, days=(OLD, "2026-11-30"))
    (tmp_path / PRUNING).mkdir()
    (tmp_path / OLD).rename(tmp_path / PRUNING / OLD)
    (tmp_path / PRUNING / OLD / "sip-0009.jsonl.gz").write_bytes(b"late")  # nothing unlinked, and it cannot go back
    assert prune(tmp_path)[OLD].codes == ["PRUNE_FILE_WITHOUT_RECEIPT", "PRUNE_HELD"]
    assert _tape(tmp_path, OLD) == [f"tape session={OLD} present=no held=yes unlinked_files=0 unlinked_bytes=0"]


def test_a_pruned_session_still_shows_the_rows_it_dropped(tmp_path: Path) -> None:
    from quantdesk_market_data.p2_report import _tape
    from quantdesk_market_data.tape import add_dropped

    archived(tmp_path, days=(OLD, "2026-11-30"))
    add_dropped(tmp_path, OLD, {"late": 2})  # rows counted after the seal live in the dropped file, not the folder
    assert prune(tmp_path)[OLD].action == "deleted" and not (tmp_path / OLD).exists()
    first, *rest = _tape(tmp_path, OLD)
    assert first.startswith(f"tape session={OLD} present=no pruned=yes")
    assert len(rest) == 1 and "dropped_late=2" in rest[0] and rest[0].endswith("complete=no")


# ---- the bucket's own word: the session's prefix listed, before anything is deleted (on by default) ----
def _key(name: str, day: str = OLD) -> tuple[str, str]:
    return (BUCKET, f"tape/{day}/{name}")


class Unreachable(MemoryStore):
    """The archive's store, except that every listing page fails: a network error, or a 5xx."""

    def __init__(self, inner: MemoryStore, error: bool) -> None:
        super().__init__()
        self.objects, self.error = inner.objects, error

    def list_page(self, bucket: str, prefix: str, token: str | None = None) -> Any:
        self.lists += 1
        if self.error:
            raise httpx.ConnectError("no route")
        return Reply(503)


def _remote(root: Path, store: Any, **kw: Any) -> Any:
    kw.setdefault("sleep", lambda s: None)  # the bucket's backoff, not waited in a test
    return {v.session: v for v in run(root, BUCKET, 7, NOW, delete=True, store=store, **kw).sessions}


def _kept_whole(root: Path, before: dict[str, bytes | str]) -> bool:
    return tree(root / OLD) == before and not (root / RECEIPTS / f"{OLD}.pruned.json").exists()


def test_a_session_whose_objects_the_bucket_confirms_is_deleted(tmp_path: Path) -> None:
    store = archived(tmp_path)
    got = _remote(tmp_path, store)
    assert got[OLD].action == "deleted" and not (tmp_path / OLD).exists()
    assert store.lists == 3 and store.heads == 0  # one listing page for each of the three deleted sessions


def test_a_session_whose_object_is_missing_from_the_bucket_is_kept(tmp_path: Path) -> None:
    store = archived(tmp_path)
    before = tree(tmp_path / OLD)
    del store.objects[_key("sip-0001.jsonl.gz")]
    got = _remote(tmp_path, store)
    assert got[OLD].action == "unproven" and got[OLD].codes == ["PRUNE_REMOTE_MISSING"]
    assert _kept_whole(tmp_path, before) and got["2026-11-17"].action == "deleted"  # the others go on


def test_a_session_whose_object_has_another_size_in_the_bucket_is_kept(tmp_path: Path) -> None:
    store = archived(tmp_path)
    before = tree(tmp_path / OLD)
    store.objects[_key(MANIFEST)] += b" "
    got = _remote(tmp_path, store)
    assert got[OLD].action == "unproven" and got[OLD].codes == ["PRUNE_REMOTE_SIZE_MISMATCH"]
    assert _kept_whole(tmp_path, before)


def test_a_session_whose_object_has_other_bytes_of_the_same_size_in_the_bucket_is_kept(tmp_path: Path) -> None:
    store = archived(tmp_path)
    before = tree(tmp_path / OLD)
    body = store.objects[_key("opra-0001.jsonl.gz")]
    store.objects[_key("opra-0001.jsonl.gz")] = bytes([body[0] ^ 1]) + body[1:]
    got = _remote(tmp_path, store)
    assert got[OLD].action == "unproven" and got[OLD].codes == ["PRUNE_REMOTE_CHECKSUM_MISMATCH"]
    assert _kept_whole(tmp_path, before)


@pytest.mark.parametrize("error", [True, False])
def test_a_bucket_that_cannot_be_reached_keeps_every_session(tmp_path: Path, error: bool) -> None:
    store = archived(tmp_path)
    before = tree(tmp_path / OLD)
    got = _remote(tmp_path, Unreachable(store, error))
    assert {v.action for v in got.values() if v.codes != ["PRUNE_MOST_RECENT_SESSION"]} == {"unproven"}
    assert got[OLD].codes == ["PRUNE_REMOTE_UNREACHABLE"] and _kept_whole(tmp_path, before)


def test_what_a_dead_prune_left_is_not_finished_while_the_bucket_lacks_an_object(tmp_path: Path) -> None:
    store = archived(tmp_path, days=(OLD, "2026-11-30"))
    (tmp_path / PRUNING).mkdir()
    (tmp_path / OLD).rename(tmp_path / PRUNING / OLD)  # as a run that died right after the move left it
    before = tree(tmp_path / PRUNING / OLD)
    del store.objects[_key("sip-0002.jsonl.gz")]
    got = _remote(tmp_path, store)
    assert got[OLD].action == "unproven" and got[OLD].codes[0] == "PRUNE_REMOTE_MISSING"
    assert tree(tmp_path / OLD) == before  # whole and receipted locally: back in the root, not one file unlinked


def test_the_command_checks_the_bucket_by_default_and_refuses_without_its_credentials(tmp_path: Path) -> None:
    store = archived(tmp_path / "tape")
    s = Settings(data_dir=tmp_path, tape_bucket=BUCKET, tape_retention_days="7")
    assert s.tape_prune_remote_check and Settings.from_env({}).tape_prune_remote_check
    before = tree(tmp_path)
    assert _prune(s, True, NOW, secrets_dir=tmp_path / "no-secrets") == 2 and tree(tmp_path) == before
    assert _prune(s, False, NOW, secrets_dir=tmp_path / "no-secrets") == 0 and store.lists == 0  # the listing: offline
    assert _prune(s, True, NOW, store=store) == 0 and store.lists > 0 and not (tmp_path / "tape" / OLD).exists()


def test_the_bucket_check_is_off_only_when_the_owner_says_0(tmp_path: Path) -> None:
    archived(tmp_path / "tape")
    for raw, on in (("0", False), ("1", True), ("off", True), ("", True)):
        assert Settings.from_env({"QD_MD_TAPE_PRUNE_REMOTE_CHECK": raw}).tape_prune_remote_check is on
    s = Settings(data_dir=tmp_path, tape_bucket=BUCKET, tape_retention_days="7", tape_prune_remote_check=False)
    assert _prune(s, True, NOW, secrets_dir=tmp_path / "no-secrets") == 0 and not (tmp_path / "tape" / OLD).exists()


def _many_parts(root: Path, parts: int) -> MemoryStore:
    """One old session of `parts` parts and a later one, sealed and uploaded as the archive does it."""
    r = rec(root)
    store = MemoryStore()
    for day in (OLD, "2026-11-30"):
        for n in range(parts if day == OLD else 1):
            r.record("opra", [{"T": "q", "n": n}], at(day))
            r.flush()
        assert r.seal(day) is not None
        assert upload(root / day, store, BUCKET)["verified"]
    store.heads = store.lists = 0
    return store


def test_a_large_session_is_confirmed_by_listing_pages_not_by_one_request_per_file(tmp_path: Path) -> None:
    # 12-15 to 12-18: a HEAD per object ran at 150-165 files a second; a session of 197,422 parts took 20 of the
    # job's 30 minutes and the next one (244,677) was killed by the unit's time limit half-way
    store = _many_parts(tmp_path, 120)
    store.page_size = 10
    got = _remote(tmp_path, store)
    assert got[OLD].action == "deleted" and not (tmp_path / OLD).exists()
    assert store.heads == 0 and store.lists == 13  # 121 objects of the old session, ten a page (2026-11-30 is newest)


def test_one_object_the_bucket_lacks_keeps_a_large_session(tmp_path: Path) -> None:
    store = _many_parts(tmp_path, 40)
    store.page_size = 7
    before = tree(tmp_path / OLD)
    del store.objects[_key("opra-0023.jsonl.gz")]
    got = _remote(tmp_path, store)
    assert (
        got[OLD].action == "unproven" and got[OLD].codes == ["PRUNE_REMOTE_MISSING"] and _kept_whole(tmp_path, before)
    )


def test_with_several_objects_wrong_the_earliest_found_gives_the_reason(tmp_path: Path) -> None:
    store = _many_parts(tmp_path, 3)
    del store.objects[_key("opra-0003.jsonl.gz")]
    store.objects[_key("opra-0001.jsonl.gz")] += b" "
    got = _remote(tmp_path, store)
    assert got[OLD].codes == ["PRUNE_REMOTE_SIZE_MISMATCH"]  # opra-0001 comes first in the names; both are found


class Flaky(MemoryStore):
    """The archive's store, whose listing fails `fails` times (a reset connection, or `status`) before it answers."""

    def __init__(self, inner: MemoryStore, fails: int, status: int | None = None) -> None:
        super().__init__()
        self.objects, self.fails, self.status, self.page_size = inner.objects, fails, status, inner.page_size

    def list_page(self, bucket: str, prefix: str, token: str | None = None) -> Any:
        if self.fails:
            self.fails -= 1
            self.lists += 1
            if self.status is None:
                raise httpx.RemoteProtocolError("connection reset")
            return Reply(self.status)
        return super().list_page(bucket, prefix, token)


@pytest.mark.parametrize("status", [None, 500, 503, 429])
def test_a_page_that_fails_once_is_asked_again_and_the_session_is_deleted(tmp_path: Path, status: int | None) -> None:
    # 12-17: one HEAD out of 197,422 failed, nothing asked it again, and the whole session was kept for a day
    flaky = Flaky(archived(tmp_path), fails=1, status=status)
    slept: list[float] = []
    got = _remote(tmp_path, flaky, sleep=slept.append)
    assert got[OLD].action == "deleted" and not (tmp_path / OLD).exists() and slept


def test_a_bucket_still_failing_after_the_tries_keeps_the_session_and_says_why(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from quantdesk_market_data.archive import TRIES

    lines: list[dict[str, Any]] = []

    class Keep(logging.Handler):
        def emit(self, record: logging.LogRecord) -> None:
            lines.append(json.loads(JsonFormatter().format(record)))

    handler = Keep()
    logging.getLogger("qd").addHandler(handler)
    try:
        store = archived(tmp_path)
        before = tree(tmp_path / OLD)
        flaky = Flaky(store, fails=10**6)
        got = _remote(tmp_path, flaky)
    finally:
        logging.getLogger("qd").removeHandler(handler)
    assert got[OLD].codes == ["PRUNE_REMOTE_UNREACHABLE"] and _kept_whole(tmp_path, before)
    why = [x for x in lines if x.get("event") == "tape prune bucket unreachable" and x.get("session") == OLD]
    assert why and why[0]["exc"] == "RemoteProtocolError" and why[0]["code"] == "transport"
    assert flaky.lists >= TRIES  # the session was tried TRIES times before it was kept


def test_a_page_the_client_cannot_read_or_a_listing_that_does_not_advance_proves_nothing(tmp_path: Path) -> None:
    from quantdesk_market_data.r2 import ListPage

    class Odd(MemoryStore):
        def __init__(self, inner: MemoryStore, how: str) -> None:
            super().__init__()
            self.objects, self.how = inner.objects, how

        def list_page(self, bucket: str, prefix: str, token: str | None = None) -> Any:
            self.lists += 1
            assert self.lists < 50, "the listing was asked for again and again: no loop guard"
            if self.how == "unreadable":
                return ListPage(200, [], readable=False)
            page = super().list_page(bucket, prefix, None)
            return ListPage(200, page.objects[:1], "same-token")  # always the same token: never ends

    for how in ("unreadable", "loop"):
        root = tmp_path / how
        store = archived(root)
        before = tree(root / OLD)
        got = _remote(root, Odd(store, how))
        assert got[OLD].codes == ["PRUNE_REMOTE_UNREADABLE"] and tree(root / OLD) == before


def test_sessions_not_reached_in_the_time_budget_are_deferred_untouched_and_the_run_ends_clean(tmp_path: Path) -> None:
    store = archived(tmp_path)
    before = {d.name: tree(d) for d in tmp_path.iterdir() if d.is_dir()}
    ticks = iter([0.0, 5.0] + [99.0] * 100)  # the first session starts in time; every later check is past the deadline
    got = _remote(tmp_path, store, deadline=10.0, clock=lambda: next(ticks))
    assert got[OLD].action == "deleted"
    later = [v for v in got.values() if v.action == "deferred"]
    assert later and all(v.codes == [OUT_OF_TIME] for v in later)
    for v in later:  # not one file touched, no record written
        assert tree(tmp_path / v.session) == before[v.session]
        assert not (tmp_path / RECEIPTS / f"{v.session}.pruned.json").exists()


def test_a_bucket_check_that_would_run_past_the_deadline_leaves_the_session_untouched(tmp_path: Path) -> None:
    store = archived(tmp_path)
    before = tree(tmp_path / OLD)
    flaky = Flaky(store, fails=1)
    now = {"t": 0.0}

    def clock() -> float:
        return now["t"]

    def sleep(s: float) -> None:
        now["t"] += s

    got = _remote(tmp_path, flaky, deadline=0.5, clock=clock, sleep=sleep)  # the retry's backoff would end past it
    assert got[OLD].action == "deferred" and got[OLD].codes == [OUT_OF_TIME] and _kept_whole(tmp_path, before)


def test_a_429_storm_on_one_session_never_condemns_the_next_unasked(tmp_path: Path) -> None:
    from quantdesk_market_data.archive import TRIES

    store = archived(tmp_path)

    class Throttled(MemoryStore):
        """429 for every page of the first session asked about; the others answer."""

        def __init__(self, inner: MemoryStore) -> None:
            super().__init__()
            self.objects = inner.objects
            self.asked: list[str] = []

        def list_page(self, bucket: str, prefix: str, token: str | None = None) -> Any:
            self.asked.append(prefix)
            if prefix == f"tape/{OLD}/":
                return Reply(429)
            return super().list_page(bucket, prefix, token)

    t = Throttled(store)
    got = _remote(tmp_path, t)
    assert got[OLD].codes == ["PRUNE_REMOTE_UNREACHABLE"] and t.asked.count(f"tape/{OLD}/") == TRIES
    later = [v for v in got.values() if v.session > OLD and v.action == "deleted"]
    assert later and all(f"tape/{v.session}/" in t.asked for v in later)  # each was asked, and proven


def test_the_deadline_is_checked_before_every_page_so_a_slow_bucket_cannot_outrun_it(tmp_path: Path) -> None:
    store = _many_parts(tmp_path, 30)
    store.page_size = 5
    before = tree(tmp_path / OLD)
    now = {"t": 0.0}

    class SlowPages(MemoryStore):
        def __init__(self, inner: MemoryStore) -> None:
            super().__init__()
            self.objects, self.page_size = inner.objects, inner.page_size

        def list_page(self, bucket: str, prefix: str, token: str | None = None) -> Any:
            now["t"] += 100.0  # each page answers after 100 s
            return super().list_page(bucket, prefix, token)

    got = _remote(tmp_path, SlowPages(store), deadline=250.0, clock=lambda: now["t"])
    assert got[OLD].action == "deferred" and got[OLD].codes == [OUT_OF_TIME] and _kept_whole(tmp_path, before)
    assert now["t"] <= 300.0  # the third page started before 250 s; no fourth was asked for


def test_an_http_error_that_is_not_a_transport_error_keeps_one_session_and_the_run_goes_on(tmp_path: Path) -> None:
    store = archived(tmp_path)
    before = tree(tmp_path / OLD)

    class Garbled(MemoryStore):
        def __init__(self, inner: MemoryStore) -> None:
            super().__init__()
            self.objects = inner.objects

        def list_page(self, bucket: str, prefix: str, token: str | None = None) -> Any:
            if prefix == f"tape/{OLD}/":
                raise httpx.DecodingError("bad gzip")
            return super().list_page(bucket, prefix, token)

    got = _remote(tmp_path, Garbled(store))
    assert got[OLD].codes == ["PRUNE_REMOTE_UNREACHABLE"] and _kept_whole(tmp_path, before)
    assert any(v.action == "deleted" for v in got.values())


def test_a_held_folder_reached_past_the_deadline_stays_under_pruning_exactly_as_it_was(tmp_path: Path) -> None:
    store = archived(tmp_path, days=(OLD, "2026-11-30"))
    (tmp_path / PRUNING).mkdir()
    (tmp_path / OLD).rename(tmp_path / PRUNING / OLD)  # as a run that died right after the move left it
    before = tree(tmp_path / PRUNING / OLD)
    for start in (99.0, 0.0):  # past the deadline at the start, and reached inside the bucket check
        ticks = iter([start] + [99.0] * 100)
        got = _remote(tmp_path, store, deadline=10.0, clock=lambda ticks=ticks: next(ticks))
        assert got[OLD].action == "deferred" and got[OLD].codes == [OUT_OF_TIME]
        assert tree(tmp_path / PRUNING / OLD) == before and not (tmp_path / OLD).exists()
        assert not (tmp_path / RECEIPTS / f"{OLD}.pruned.json").exists()


def test_files_confirmed_by_their_size_alone_are_counted_in_the_log(tmp_path: Path) -> None:
    from quantdesk_market_data.r2 import Listed, ListPage

    lines: list[dict[str, Any]] = []

    class Keep(logging.Handler):
        def emit(self, record: logging.LogRecord) -> None:
            lines.append(json.loads(JsonFormatter().format(record)))

    class NoMd5(MemoryStore):
        def __init__(self, inner: MemoryStore) -> None:
            super().__init__()
            self.objects = inner.objects

        def list_page(self, bucket: str, prefix: str, token: str | None = None) -> Any:
            page = super().list_page(bucket, prefix, token)
            return ListPage(200, [Listed(o.key, o.size, '"abc-2"') for o in page.objects], page.next_token)

    handler = Keep()
    logging.getLogger("qd").addHandler(handler)
    try:
        got = _remote(tmp_path, NoMd5(archived(tmp_path)))
    finally:
        logging.getLogger("qd").removeHandler(handler)
    assert got[OLD].action == "deleted"
    mine = [x for x in lines if x.get("event") == "tape prune confirmed by size only" and x.get("session") == OLD]
    assert mine and mine[0]["files"] == 4


def test_the_budget_is_the_units_limit_less_the_margin_and_the_old_budget_without_one() -> None:
    from quantdesk_market_data.__main__ import prune_budget_s
    from quantdesk_market_data.prune import PRUNE_BUDGET_S, PRUNE_MARGIN_S

    assert prune_budget_s({"QD_JOB_TIMEOUT_S": "1800"}) == 1800 - PRUNE_MARGIN_S == PRUNE_BUDGET_S
    assert prune_budget_s({"QD_JOB_TIMEOUT_S": "3600"}) == 3600 - PRUNE_MARGIN_S
    for raw in ("", "abc", "0300", "300", "-5", "1e4"):
        assert prune_budget_s({"QD_JOB_TIMEOUT_S": raw}) == PRUNE_BUDGET_S
    assert prune_budget_s({}) == PRUNE_BUDGET_S


def test_a_deleting_run_out_of_time_pages_deferred_and_never_resolves_an_unproven_page(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from quantdesk_market_data import __main__ as entry
    from tests.helpers import RecordingPages

    pages = RecordingPages()
    monkeypatch.setattr(time, "sleep", lambda s: None)
    monkeypatch.setattr(entry, "_pager", lambda settings, secrets_dir, owner: pages)
    store = archived(tmp_path / "tape")
    s = Settings(data_dir=tmp_path, tape_bucket=BUCKET, tape_retention_days="7")
    monkeypatch.setattr(entry, "prune_budget_s", lambda env: 0.0)  # the deadline is the start: nothing is reached
    before = tree(tmp_path / "tape" / OLD)
    assert _prune(s, True, NOW, store=store) == 0
    assert tree(tmp_path / "tape" / OLD) == before and store.lists == 0
    assert pages.fired and pages.fired[-1][0] == "md-prune-deferred" and OLD in pages.fired[-1][2]
    assert "md-prune-unproven" not in {k for k, _, _ in pages.resolved}
    assert is_page_safe(pages.fired[-1][1]) and is_page_safe(pages.fired[-1][2])
    monkeypatch.setattr(entry, "prune_budget_s", lambda env: 1500.0)  # a run with time: everything resolves
    assert _prune(s, True, NOW, store=store) == 0
    assert {"md-prune-deferred", "md-prune-unproven"} <= {k for k, _, _ in pages.resolved}


def test_each_session_is_logged_as_soon_as_it_is_decided(tmp_path: Path) -> None:
    store = archived(tmp_path)
    order: list[str] = []
    seen = {"deleted_before_last": False}

    def on(v: Any) -> None:
        order.append(v.session)
        if v.session != OLD and not (tmp_path / OLD).exists():
            seen["deleted_before_last"] = True

    _remote(tmp_path, store, on_session=on)
    assert order and order == sorted(order) and seen["deleted_before_last"]


def test_r2_lists_one_page_signed_with_its_query_and_reads_sizes_etags_and_the_next_token() -> None:
    from quantdesk_market_data.r2 import R2, canonical_query
    from tests.helpers import KEY, SECRET

    seen: list[httpx.Request] = []
    body = (
        b'<?xml version="1.0" encoding="UTF-8"?><ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">'
        b"<IsTruncated>true</IsTruncated><NextContinuationToken>tok/2+=</NextContinuationToken>"
        b"<Contents><Key>tape/2026-11-16/manifest.json</Key><Size>123</Size><ETag>&quot;" + b"a" * 32 + b"&quot;</ETag>"
        b'</Contents><Contents><Key>tape/2026-11-16/sip-0001.jsonl.gz</Key><Size>7</Size><ETag>"x-2"</ETag></Contents>'
        b"</ListBucketResult>"
    )

    def answer(req: httpx.Request) -> httpx.Response:
        seen.append(req)
        return httpx.Response(200, content=body)

    r2 = R2("0" * 32, KEY, SECRET, client=httpx.Client(transport=httpx.MockTransport(answer)))
    page = r2.list_page(BUCKET, "tape/2026-11-16/", "tok/2+=")
    assert page.status == 200 and page.readable and page.next_token == "tok/2+="
    assert [(o.key, o.size, o.etag) for o in page.objects] == [
        ("tape/2026-11-16/manifest.json", 123, '"' + "a" * 32 + '"'),
        ("tape/2026-11-16/sip-0001.jsonl.gz", 7, '"x-2"'),
    ]
    req = seen[0]
    assert req.method == "GET" and req.url.path == f"/{BUCKET}"
    assert req.url.query.decode() == canonical_query(
        {"list-type": "2", "prefix": "tape/2026-11-16/", "max-keys": "1000", "continuation-token": "tok/2+="}
    )
    assert "continuation-token=tok%2F2%2B%3D" in req.url.query.decode()


@pytest.mark.parametrize(
    "body",
    [
        b"not xml",
        b"<Error><Code>InternalError</Code></Error>",
        b'<!DOCTYPE x [<!ENTITY a "b">]><ListBucketResult><Contents><Key>&a;</Key></Contents></ListBucketResult>',
        b"<ListBucketResult><IsTruncated>true</IsTruncated></ListBucketResult>",  # truncated with no token
        b"<ListBucketResult><Contents><Size>1</Size></Contents></ListBucketResult>",  # an object without a key
    ],
)
def test_r2_a_listing_body_it_cannot_read_is_unreadable_never_an_empty_bucket(body: bytes) -> None:
    from quantdesk_market_data.r2 import R2
    from tests.helpers import KEY, SECRET

    r2 = R2(
        "0" * 32,
        KEY,
        SECRET,
        client=httpx.Client(transport=httpx.MockTransport(lambda r: httpx.Response(200, content=body))),
    )
    page = r2.list_page(BUCKET, "tape/2026-11-16/")
    assert not page.readable and page.objects == []


def test_r2_a_listing_that_is_not_200_carries_its_status_and_retry_after() -> None:
    from quantdesk_market_data.r2 import R2
    from tests.helpers import KEY, SECRET

    answer = httpx.Response(429, headers={"Retry-After": "3"})
    r2 = R2("0" * 32, KEY, SECRET, client=httpx.Client(transport=httpx.MockTransport(lambda r: answer)))
    page = r2.list_page(BUCKET, "tape/2026-11-16/")
    assert (page.status, page.retry_after, page.objects) == (429, 3.0, [])


def test_r2_head_reads_the_size_and_the_etag() -> None:
    from quantdesk_market_data.r2 import R2
    from tests.helpers import KEY, SECRET

    seen: list[str] = []

    def answer(req: httpx.Request) -> httpx.Response:
        seen.append(req.method)
        if req.url.path.endswith("/gone"):
            return httpx.Response(404)
        return httpx.Response(200, headers={"Content-Length": "123", "ETag": '"' + "a" * 32 + '"'})

    r2 = R2("0" * 32, KEY, SECRET, client=httpx.Client(transport=httpx.MockTransport(answer)))
    got = r2.head(BUCKET, "tape/2026-11-16/manifest.json")
    assert (got.status, got.size, got.etag) == (200, 123, '"' + "a" * 32 + '"') and seen == ["HEAD"]
    assert r2.head(BUCKET, "tape/2026-11-16/gone").status == 404


# ---- an archive the tape lock refuses is not silent ----
def test_an_archive_refused_by_the_tape_lock_pages_like_a_failed_upload_and_resolves_when_it_runs(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import fcntl

    from quantdesk_market_data import __main__ as entry
    from tests.helpers import RecordingPages

    pages = RecordingPages()
    monkeypatch.setattr(time, "sleep", lambda s: None)
    monkeypatch.setattr(entry, "_pager", lambda settings, secrets_dir, owner: pages)
    r = rec(tmp_path / "tape")
    r.record("sip", [{"T": "q"}], at(OLD))
    r.flush()
    s, store = Settings(data_dir=tmp_path, tape_bucket=BUCKET), MemoryStore()
    fd = os.open(tmp_path / "tape" / "tape.lock", os.O_CREAT | os.O_RDWR, 0o600)
    fcntl.flock(fd, fcntl.LOCK_EX)
    try:
        assert entry._archive(s, tmp_path / "x", store) == 2
    finally:
        os.close(fd)
    assert [(k, p) for k, _, _, p in pages.fired] == [("md-archive-locked", 4)]  # an upload failure's priority
    assert "tape_locked" in pages.fired[0][2].lower()
    assert entry._archive(s, tmp_path / "x", store) == 0
    assert "md-archive-locked" in [k for k, _, _ in pages.resolved]


# ---- the nightly prune is not silent: pages and a healthchecks ping ----
def test_the_deleting_prune_pages_a_refusal_and_an_unproven_session_and_resolves_on_a_clean_run(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:

    from quantdesk_market_data import __main__ as entry
    from tests.helpers import RecordingPages

    pages = RecordingPages()
    monkeypatch.setattr(time, "sleep", lambda s: None)
    monkeypatch.setattr(entry, "_pager", lambda settings, secrets_dir, owner: pages)
    store = archived(tmp_path / "tape")
    s = Settings(data_dir=tmp_path, tape_bucket=BUCKET, tape_retention_days="7")
    # a listing by hand never pages, even when refused
    assert _prune(Settings(data_dir=tmp_path, tape_bucket=BUCKET, tape_retention_days="x"), False, NOW) == 2
    assert pages.fired == []
    # refused: no R2 credentials for the bucket check
    assert _prune(s, True, NOW, secrets_dir=tmp_path / "no-secrets") == 2
    assert [(k, p) for k, _, _, p in pages.fired] == [("md-prune-refused", 4)]
    assert "tape_prune_remote_unset" in pages.fired[-1][2]
    # a session past retention kept unproven: the page names the session and the code
    body = store.objects.pop(_key("sip-0001.jsonl.gz"))
    assert _prune(s, True, NOW, store=store) == 1
    assert pages.fired[-1][0] == "md-prune-unproven" and pages.fired[-1][3] == 4
    assert "prune_remote_missing" in pages.fired[-1][2] and OLD in pages.fired[-1][2]
    for _, title, message, _ in pages.fired:
        assert is_page_safe(title) and is_page_safe(message)
    # a clean run resolves both
    store.objects[_key("sip-0001.jsonl.gz")] = body
    assert _prune(s, True, NOW, store=store) == 0
    assert {"md-prune-refused", "md-prune-unproven"} <= {k for k, _, _ in pages.resolved}


def test_the_deleting_prune_pings_its_healthchecks_check_and_the_listing_does_not(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from quantdesk_market_data import __main__ as entry
    from quantdesk_market_data import pings

    sent: list[tuple[str, int]] = []

    def report(hc: object, slug: str, rc: int) -> bool:
        sent.append((slug, rc))
        return True

    monkeypatch.setattr(pings, "report", report)
    monkeypatch.setattr(entry, "SECRETS_DIR", tmp_path / "no-secrets")
    archived(tmp_path / "tape")
    for k, v in {"QD_MD_DATA_DIR": str(tmp_path), "QD_MD_TAPE_BUCKET": BUCKET}.items():
        monkeypatch.setenv(k, v)
    monkeypatch.delenv("QD_MD_TAPE_RETENTION_DAYS", raising=False)
    monkeypatch.delenv("QD_MD_TAPE_PRUNE_REMOTE_CHECK", raising=False)
    assert main(["prune"]) == 0 and sent == []
    assert main(["prune", "--delete"]) == 2  # no R2 credentials: refused, and the check is told
    assert sent == [("qd-market-data-prune", 2)] and pings.PRUNE == "qd-market-data-prune"
