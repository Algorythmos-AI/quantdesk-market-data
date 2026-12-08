"""The tape prune: a local session is deleted only when its upload receipt accounts for every byte of it."""

from __future__ import annotations

import datetime as dt
import json
import logging
import os
from pathlib import Path
from typing import Any

import pytest
import yaml

from quantdesk_market_data import logs
from quantdesk_market_data.__main__ import _prune, main
from quantdesk_market_data.archive import RECEIPTS, sealed, upload, upload_all
from quantdesk_market_data.errors import PruneRefused
from quantdesk_market_data.logs import JsonFormatter
from quantdesk_market_data.prune import PRUNING, retention_days, run
from quantdesk_market_data.settings import Settings
from quantdesk_market_data.tape import DEGRADED_MARK, HEAD, MANIFEST, sha256_file
from tests.unit.test_tape import MemoryStore, rec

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
    return store


def tree(root: Path) -> dict[str, bytes | str]:
    """Every path under `root` with its bytes (a link: where it points), to prove nothing changed."""
    out: dict[str, bytes | str] = {}
    for p in sorted(root.rglob("*")):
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
@pytest.mark.parametrize("raw", [None, "", "  "])
def test_prune_refuses_when_the_retention_is_unset_there_is_no_default(tmp_path: Path, raw: str | None) -> None:
    archived(tmp_path / "tape")
    before = tree(tmp_path)
    with pytest.raises(PruneRefused) as e:
        retention_days(raw)
    assert e.value.codes == ("TAPE_RETENTION_UNSET",)
    s = Settings(data_dir=tmp_path, tape_bucket=BUCKET, tape_retention_days=raw)
    assert _prune(s, True, NOW) == 2 and tree(tmp_path) == before
    assert Settings().tape_retention_days is None and Settings.from_env({}).tape_retention_days is None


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
    assert prune(tmp_path, 14, now=exactly - dt.timedelta(seconds=1))["2026-11-17"].action == "kept"
    assert prune(tmp_path, 14, now=exactly)["2026-11-17"].action == "deleted"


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
    before = tree(tmp_path)
    assert main(["prune", "--delete"]) == 2  # no retention set: refused, whatever the flag
    monkeypatch.setenv("QD_MD_TAPE_RETENTION_DAYS", "1")
    assert main(["prune"]) == 0 and tree(tmp_path) == before
    assert main(["prune", "--delete"]) == 0 and not (tmp_path / "tape" / old).exists()
    assert (tmp_path / "tape" / newest / MANIFEST).exists()
    with pytest.raises(SystemExit):
        main(["archive", "--delete"])  # the flag belongs to prune alone


def test_the_prune_is_not_a_scheduled_job() -> None:
    jobs = yaml.safe_load((Path(__file__).parents[2] / "jobs.yaml").read_text(encoding="utf-8"))["jobs"]
    assert not [j["name"] for j in jobs if "prune" in j["name"] or "prune" in j.get("args", [])]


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
        calls["n"] += 1
        if calls["n"] == 2:
            raise OSError("the disk went away")
        real(path, *a, **k)

    monkeypatch.setattr(os, "unlink", dies)
    out = run(tmp_path, BUCKET, 7, NOW, delete=True)
    monkeypatch.setattr(os, "unlink", real)
    assert [(v.action, v.codes) for v in out.unproven] == [("failed", ["PRUNE_DELETE_FAILED"])]
    # consistent: the session is out of the tape root in one piece, a record says a prune is under way
    assert not (tmp_path / OLD).exists()
    left = sorted(p.name for p in (tmp_path / PRUNING / OLD).iterdir())
    assert MANIFEST in left and len(left) == 3  # one file gone, the manifest still there
    record = json.loads((tmp_path / RECEIPTS / f"{OLD}.pruned.json").read_text())
    assert record["state"] == "pruning" and record["files"] == 4 and record["bytes"] == size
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
    before = tree(tmp_path)
    got = prune(tmp_path)
    assert got[OLD].action == "unproven" and got[OLD].codes == ["PRUNE_SIZE_MISMATCH"] and tree(tmp_path) == before


def test_what_a_dead_prune_left_is_kept_when_the_retention_has_been_raised_since(tmp_path: Path) -> None:
    archived(tmp_path, days=(OLD, "2026-11-30"))
    (tmp_path / PRUNING).mkdir()
    (tmp_path / OLD).rename(tmp_path / PRUNING / OLD)  # moved by a run under a 7-day retention, then it stopped
    before = tree(tmp_path)
    got = prune(tmp_path, retention=30)  # the owner now keeps 30 days: the session is inside the retention again
    assert got[OLD].action == "unproven" and got[OLD].codes == ["PRUNE_LEFTOVER_IN_RETENTION"]
    assert tree(tmp_path) == before
    assert prune(tmp_path, retention=7)[OLD].action == "deleted"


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
    archived(tmp_path / "tape")
    s = Settings(data_dir=tmp_path, tape_bucket=BUCKET, tape_retention_days="7")
    receipt(tmp_path / "tape").unlink()
    assert _prune(s, False, NOW) == 1 and _prune(s, True, NOW) == 1  # listed or deleting: it says so
    assert (tmp_path / "tape" / OLD / MANIFEST).exists() and not (tmp_path / "tape" / "2026-11-17").exists()


def test_each_session_gets_one_log_line_of_counts_and_bytes_and_no_file_name(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    archived(tmp_path / "tape")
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
    assert _prune(Settings(data_dir=tmp_path, tape_bucket=BUCKET, tape_retention_days="7"), True, NOW) == 1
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
