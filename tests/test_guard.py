# FILE: tests/test_guard.py
"""Unit tests for the staging->landing guard (pure python, no Spark)."""
import gzip, hashlib, json, os, sys
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
from txn.guard import file_facts, plan_batch  # noqa: E402

ROWS = [json.dumps({"txn_id": f"T{i:012d}", "amount": 1.5}) for i in range(5)]


def w(d, name, text=None, data=None):
    os.makedirs(d, exist_ok=True)
    p = os.path.join(d, name)
    with open(p, "wb") as f:
        f.write(data if data is not None else text.encode())
    return p


def sha(p):
    return hashlib.sha256(open(p, "rb").read()).hexdigest()


def ready(tmp_path, files):
    d = str(tmp_path / "batch_000950")
    for n, t in files.items():
        w(d, n, t)
    w(d, "_SUCCESS", "")
    return d


def test_file_facts_counts_rows_and_hash(tmp_path):
    p = w(str(tmp_path), "a.json", "\n".join(ROWS) + "\n")
    f = file_facts(p)
    assert f["rows"] == 5 and f["size"] == os.path.getsize(p) and f["sha256"] == sha(p) and f["error"] is None


def test_file_facts_gzip_and_corrupt_gzip(tmp_path):
    p = w(str(tmp_path), "a.json.gz", data=gzip.compress(("\n".join(ROWS) + "\n").encode()))
    assert file_facts(p)["rows"] == 5
    bad = w(str(tmp_path), "b.json.gz", data=gzip.compress(b"x" * 1000)[:20])
    assert file_facts(bad)["error"].startswith("corrupt")


def test_not_ready_without_success_marker(tmp_path):
    d = str(tmp_path / "batch_000950"); w(d, "a.json", "\n".join(ROWS))
    assert plan_batch(d, False, set())["action"] == "NOT_READY"


def test_land_new_batch(tmp_path):
    d = ready(tmp_path, {"a.json": "\n".join(ROWS) + "\n"})
    p = plan_batch(d, False, set())
    assert p["action"] == "LAND" and [f["decision"] for f in p["files"]] == ["land"] and p["alerts"] == []


def test_renamed_duplicate_rejected_with_warn(tmp_path):
    d = ready(tmp_path, {"renamed.json": "\n".join(ROWS) + "\n"})
    h = sha(os.path.join(d, "renamed.json"))
    p = plan_batch(d, False, {h})
    assert p["action"] == "LAND" and p["files"][0]["decision"] == "reject" and p["files"][0]["reason"] == "duplicate_sha256"
    assert p["alerts"][0][0] == "WARN" and p["alerts"][0][1] == "DUPLICATE_FILE"


def test_duplicate_inside_same_batch(tmp_path):
    t = "\n".join(ROWS) + "\n"
    p = plan_batch(ready(tmp_path, {"a.json": t, "b.json": t}), False, set())
    assert [f["decision"] for f in p["files"]] == ["land", "reject"]


def test_zero_byte_file_rejected(tmp_path):
    p = plan_batch(ready(tmp_path, {"a.json": "\n".join(ROWS), "empty.json": ""}), False, set())
    dec = {f["name"]: (f["decision"], f["reason"]) for f in p["files"]}
    assert dec["empty.json"] == ("reject", "empty_file") and dec["a.json"][0] == "land"


def test_corrupt_file_holds_whole_batch(tmp_path):
    d = ready(tmp_path, {"a.json": "\n".join(ROWS)})
    w(d, "b.json.gz", data=b"\x1f\x8b\x08garbage")
    p = plan_batch(d, False, set())
    assert p["action"] == "HOLD" and p["alerts"][0][:2] == ("ERROR", "CORRUPT_FILE")


def test_too_large_holds(tmp_path):
    p = plan_batch(ready(tmp_path, {"a.json": "\n".join(ROWS)}), False, set(), max_file_bytes=10)
    assert p["action"] == "HOLD" and p["alerts"][0][1] == "FILE_TOO_LARGE"


def test_producer_manifest_pass(tmp_path):
    t = "\n".join(ROWS) + "\n"
    d = ready(tmp_path, {"a.json": t})
    w(d, "_manifest.json", json.dumps({"files": [{"name": "a.json", "rows": 5, "sha256": sha(os.path.join(d, "a.json"))}]}))
    p = plan_batch(d, False, set(), require_manifest=True)
    assert p["action"] == "LAND" and p["manifest"] == "match"


def test_producer_manifest_mismatch_holds(tmp_path):
    d = ready(tmp_path, {"a.json": "\n".join(ROWS[:3]) + "\n"})          # truncated: 3 rows, manifest says 5
    w(d, "_manifest.json", json.dumps({"files": [{"name": "a.json", "rows": 5, "sha256": "0" * 64}]}))
    p = plan_batch(d, False, set())
    assert p["action"] == "HOLD" and p["alerts"][0][:2] == ("ERROR", "MANIFEST_MISMATCH")


def test_producer_manifest_missing_file_holds(tmp_path):
    d = ready(tmp_path, {"a.json": "\n".join(ROWS)})
    w(d, "_manifest.json", json.dumps({"files": [{"name": "a.json", "rows": 5}, {"name": "b.json", "rows": 5}]}))
    p = plan_batch(d, False, set())
    assert p["action"] == "HOLD" and "b.json" in p["alerts"][0][2]


def test_required_manifest_absent_holds(tmp_path):
    p = plan_batch(ready(tmp_path, {"a.json": "\n".join(ROWS)}), False, set(), require_manifest=True)
    assert p["action"] == "HOLD" and p["alerts"][0][1] == "MANIFEST_MISSING"


def test_batch_already_landed_same_content_skips(tmp_path):
    d = ready(tmp_path, {"a.json": "\n".join(ROWS)})
    p = plan_batch(d, True, {sha(os.path.join(d, "a.json"))})
    assert p["action"] == "SKIP" and p["alerts"] == []


def test_batch_already_landed_new_content_is_overwrite_attempt(tmp_path):
    p = plan_batch(ready(tmp_path, {"a.json": "\n".join(ROWS)}), True, set())
    assert p["action"] == "HOLD" and p["alerts"][0][:2] == ("ERROR", "OVERWRITE_ATTEMPT")
