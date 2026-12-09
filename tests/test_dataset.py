# FILE: tests/test_dataset.py
"""The tutorial dataset: generator is deterministic, counts match the GUIDE, and the guard decides each guard-test batch
as the GUIDE says (pure python, no Spark)."""
import hashlib, json, os, re, subprocess, sys
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
from txn.guard import file_facts, plan_batch  # noqa: E402

ROOT = os.path.join(os.path.dirname(__file__), "..")


def build(tmp_path, name="ds"):
    out = tmp_path / name
    subprocess.run([sys.executable, os.path.join(ROOT, "tools", "make_dataset.py"), "--out", str(out)], check=True, capture_output=True)
    return out


def lines(p):
    return sum(1 for ln in open(p, "rb") if ln.strip())


def tree(d):
    return {os.path.relpath(os.path.join(r, f), d): hashlib.sha256(open(os.path.join(r, f), "rb").read()).hexdigest()
            for r, _, fs in os.walk(d) for f in fs}


def test_deterministic(tmp_path):
    assert tree(build(tmp_path, "a")) == tree(build(tmp_path, "b"))


def test_counts(tmp_path):
    d = build(tmp_path)
    assert lines(d / "golden/batch_000900/part-00000.json") == 1020
    assert lines(d / "golden/batch_000900/part-00001.json") == 10
    assert lines(d / "golden/batch_000901/part-00000.json") == 70
    assert lines(d / "incremental/batch_000001/part-00000.json") + lines(d / "incremental/batch_000001/part-00001.json") == 20000
    assert lines(d / "incremental/batch_000002/part-00000.json") == 200
    assert lines(d / "incremental/batch_000002/part-00001.json") == 10000
    assert lines(d / "ref/merchants.csv") == 50001
    assert lines(d / "guard_tests/batch_000914/part-00000.json") == 2000
    for b in ("golden/batch_000900", "golden/batch_000901", "incremental/batch_000001", "incremental/batch_000002"):
        assert (d / b / "_SUCCESS").exists() and (d / b / "_SUCCESS").stat().st_size == 0
        m = json.load(open(d / b / "_manifest.json"))
        for e in m["files"]:
            f = file_facts(str(d / b / e["name"]))
            assert (f["rows"], f["sha256"]) == (e["rows"], e["sha256"])


def test_no_future_or_relative_dates_in_fixed_sets(tmp_path):
    d = build(tmp_path)
    txt = open(d / "golden/batch_000900/part-00000.json").read()
    assert txt.count('"event_ts": "2099-01-01T00:00:00Z"') == 2   # the 2 FUTURE_EVENT_TS rows never become valid


def test_guard_decisions(tmp_path):
    d = build(tmp_path)
    g1 = {file_facts(str(d / "golden/batch_000900" / n))["sha256"] for n in ("part-00000.json", "part-00001.json")}
    plan = lambda b: plan_batch(str(d / "guard_tests" / b), False, set(g1))
    p = plan("batch_000910")
    assert p["action"] == "LAND" and [f["reason"] for f in p["files"]] == ["duplicate_sha256"] and p["alerts"][0][1] == "DUPLICATE_FILE"
    p = plan("batch_000911")
    assert sorted((f["name"], f["decision"], f["reason"]) for f in p["files"]) == [("part-00000.json", "reject", "empty_file"), ("part-00001.json", "land", "")]
    assert plan("batch_000912")["alerts"][0][1] == "BAD_FILE_NAME"
    assert plan("batch_000913")["alerts"][0][1] == "MANIFEST_INVALID"
    p = plan("batch_000914")
    assert p["action"] == "LAND" and p["manifest"] == "match"
    p = plan("batch_000915")
    assert p["action"] == "HOLD" and p["alerts"][0][1] == "MANIFEST_MISMATCH"


def test_ci_actions_pinned_by_sha():
    y = open(os.path.join(ROOT, ".github", "workflows", "ci.yml")).read()
    uses = re.findall(r"uses:\s*([^\s#]+)", y)
    assert uses and all(re.fullmatch(r"[\w.-]+/[\w.-]+@[0-9a-f]{40}", u) for u in uses), uses
    assert "contents: read" in y
