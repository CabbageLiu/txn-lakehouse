# FILE: tests/test_contract_locks_ci.py
"""Contract, locks, crash-resume and CI-safety tests. Pure python, no Spark."""
import json, os, re, sys
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
from txn.guard import plan_batch, batch_seen, reconcile_decision  # noqa: E402
from txn import contract, locks  # noqa: E402

BUNDLE = os.path.join(os.path.dirname(__file__), "..")


def mk(tmp_path, name, files):
    d = tmp_path / name
    d.mkdir()
    for n, t in files.items():
        (d / n).write_text(t)
    (d / "_SUCCESS").write_text("")
    return str(d)


# F1: amount scale 4 everywhere
def test_f1_default_scale_4():
    assert contract.DEFAULT_AMOUNT_SCALE == 4
    assert "amount DECIMAL(18,4)" in contract.bronze_hints(contract.DEFAULT_AMOUNT_SCALE)
    if not os.path.exists(os.path.join(BUNDLE, "src", "pipeline_job.py")):
        import pytest
        pytest.skip("src/pipeline_job.py not created yet (GUIDE Step 6); the full run in Step 21 and CI include it")
    pj = open(os.path.join(BUNDLE, "src", "pipeline_job.py")).read()
    assert '("amount_scale", "2")' not in pj
    jy = open(os.path.join(BUNDLE, "resources", "jobs.yml")).read()
    assert not re.search(r"amount_scale, default: \"2\"", jy)


# F2: replay parses amount at bronze scale
def test_f2_replay_schema_keeps_scale():
    assert "amount DECIMAL(18,4)" in contract.replay_schema(4)
    assert "DECIMAL(18,2)" not in contract.replay_schema(4)


def test_f2_row_hash_amount_scale_independent():
    # the hash expression normalises amount so 12.50 (18,2) and 12.5000 (18,4) hash the same
    assert "CAST(amount AS DECIMAL(38,6))" in contract.ROW_HASH_AMOUNT_SQL


# F3: batch seen via manifest / landing / archive
def test_f3_batch_seen_archive_and_manifest(tmp_path):
    land, arc = tmp_path / "landing", tmp_path / "archive"
    land.mkdir(); arc.mkdir(); (arc / "batch_000900").mkdir()
    assert batch_seen("batch_000900", set(), str(land), str(arc))          # archived dir
    assert batch_seen("batch_000901", {"batch_000901"}, str(land), str(arc))  # manifest only
    assert not batch_seen("batch_000902", set(), str(land), str(arc))


def test_f3_changed_resend_of_archived_batch_holds(tmp_path):
    d = mk(tmp_path, "batch_000900", {"a.json": '{"txn_id":"X"}\n'})
    p = plan_batch(d, True, known_hashes=set())
    assert p["action"] == "HOLD" and p["alerts"][0][1] == "OVERWRITE_ATTEMPT"


# F4: malformed manifest / unreadable file -> HOLD, never raise
def test_f4_malformed_manifest_holds(tmp_path):
    d = mk(tmp_path, "batch_000101", {"a.json": '{"txn_id":"X"}\n', "_manifest.json": "{not json"})
    p = plan_batch(d, False, set())
    assert p["action"] == "HOLD" and p["alerts"][0][1] == "MANIFEST_INVALID"
    d2 = mk(tmp_path, "batch_000102", {"a.json": '{"txn_id":"X"}\n', "_manifest.json": json.dumps({"files": [{"rows": "x"}]})})
    assert plan_batch(d2, False, set())["alerts"][0][1] == "MANIFEST_INVALID"


def test_f4_unreadable_file_holds(tmp_path, monkeypatch):
    d = mk(tmp_path, "batch_000103", {"a.json": '{"txn_id":"X"}\n'})
    import txn.guard as g
    def boom(p):
        raise FileNotFoundError(p)
    monkeypatch.setattr(g, "file_facts", boom)
    p = g.plan_batch(d, False, set())
    assert p["action"] == "HOLD" and p["alerts"][0][1] == "FILE_UNREADABLE"


# F5: UPDATE-based lock
def test_f5_lock_is_conditional_update():
    s = locks.acquire_sql("c.ops.locks", "silver", "123", 3)
    assert s.strip().upper().startswith("UPDATE") and "owner IS NULL" in s and "name = 'silver'" in s
    assert "INSERT" not in locks.acquire_sql("t", "silver", "1", 3).upper()
    assert locks.acquired(1) and not locks.acquired(0) and not locks.acquired(2)
    assert "owner = NULL" in locks.release_sql("t", "silver", "1")
    assert set(locks.LOCK_NAMES) >= {"land", "bronze", "silver", "gold"}


# F6: crash-safe land reconcile
def test_f6_reconcile_decision():
    assert reconcile_decision(dst_exists=True, src_exists=False) == "landed"
    assert reconcile_decision(dst_exists=False, src_exists=True) == "resume"
    assert reconcile_decision(dst_exists=True, src_exists=True) == "landed"
    assert reconcile_decision(dst_exists=False, src_exists=False) == "lost"


# F7: the CI workflow has the safe split shape
def ci_jobs(text):
    """Split the 'jobs:' section of a workflow into {job_name: job_text} (job keys are indented by exactly 2 spaces)."""
    jobs, cur, inside = {}, None, False
    for ln in text.split("\n"):
        if re.match(r"^\S", ln):
            inside, cur = ln.startswith("jobs:"), None
            continue
        m = re.match(r"^  ([A-Za-z0-9_-]+):", ln)
        if inside and m:
            cur = m.group(1)
            jobs[cur] = ""
        elif inside and cur:
            jobs[cur] += ln + "\n"
    return jobs


def ci_problems(text):
    """A job that can run on pull_request must not see an environment or a secret unless it is guarded to push events."""
    out = ["@main/@master pin"] if "@main" in text or "@master" in text else []
    if "pull_request" in text:
        for name, body in ci_jobs(text).items():
            if ("environment:" in body or "secrets." in body) and not re.search(r"if:.*github\.event_name\s*==\s*'push'", body):
                out.append(f"job {name} gets an environment/secret on pull_request")
    return out


def test_f7_ci_yaml_safe():
    ci = open(os.path.join(BUNDLE, ".github", "workflows", "ci.yml")).read()
    jobs = ci_jobs(ci)
    assert {"test", "validate-deploy"} <= set(jobs), sorted(jobs)
    assert ci_problems(ci) == []
    # negative check: the same file with a secret pushed into the PR job must be caught
    bad = ci.replace("\n  test:", "\n  test:\n    env:\n      T: ${{ secrets.DATABRICKS_TOKEN }}", 1)
    assert bad != ci and ci_problems(bad) == ["job test gets an environment/secret on pull_request"]


# review B N1: resume a partially landed batch instead of a false OVERWRITE_ATTEMPT
def test_n1_resume_partial_batch(tmp_path):
    import hashlib
    d = mk(tmp_path, "batch_000200", {"f2.json": '{"txn_id":"B"}\n'})          # f1 already moved, f2 left in staging
    sha2 = hashlib.sha256(open(os.path.join(d, "f2.json"), "rb").read()).hexdigest()
    p = plan_batch(d, True, known_hashes={"sha_f1"}, resume_hashes={sha2})   # C7: production known excludes landing rows
    assert p["action"] == "LAND" and p["files"][0]["decision"] == "land" and p["files"][0]["reason"] == "resume"
    assert not [a for a in p["alerts"] if a[0] == "ERROR"]


def test_n1_reconcile_keeps_intent_for_unmoved_file():
    assert reconcile_decision(dst_exists=False, src_exists=True) == "resume"


# review B N2: unsafe names never reach SQL
def test_n2_bad_file_name_holds(tmp_path):
    d = mk(tmp_path, "batch_000201", {"a'b.json": '{"txn_id":"X"}\n'})
    p = plan_batch(d, False, set())
    assert p["action"] == "HOLD" and p["alerts"][0][1] == "BAD_FILE_NAME"
    d2 = mk(tmp_path, "batch_00020x", {"a.json": '{"txn_id":"X"}\n'})
    assert plan_batch(d2, False, set())["alerts"][0][1] == "BAD_FILE_NAME"


# review C C1: zero-byte (reject) files must not count as "new content" when resuming an interrupted batch
def test_c1_resume_with_empty_file(tmp_path):
    import hashlib
    d = mk(tmp_path, "batch_000202", {"f2.json": '{"txn_id":"B"}\n', "empty.json": ""})
    sha2 = hashlib.sha256(open(os.path.join(d, "f2.json"), "rb").read()).hexdigest()
    p = plan_batch(d, True, known_hashes=set(), resume_hashes={sha2})
    assert p["action"] == "LAND" and not [a for a in p["alerts"] if a[0] == "ERROR"], p
    dec = {f["name"]: (f["decision"], f["reason"]) for f in p["files"]}
    assert dec["f2.json"] == ("land", "resume") and dec["empty.json"] == ("reject", "empty_file")


def test_c1_seen_batch_only_empty_file_is_skip(tmp_path):
    d = mk(tmp_path, "batch_000203", {"empty.json": ""})
    p = plan_batch(d, True, known_hashes=set())
    assert p["action"] == "SKIP" and p["files"][0]["reason"] == "empty_file"


# review C C2: resume must not bypass sha dedup
def test_c2_resume_twin_files(tmp_path):
    import hashlib
    d = mk(tmp_path, "batch_000204", {"fa.json": '{"txn_id":"T"}\n', "fb.json": '{"txn_id":"T"}\n'})
    x = hashlib.sha256(open(os.path.join(d, "fa.json"), "rb").read()).hexdigest()
    p = plan_batch(d, True, known_hashes=set(), resume_hashes={x})
    assert p["action"] == "LAND"
    assert sorted(f["decision"] for f in p["files"]) == ["land", "reject"]


def test_c2_resume_hash_already_known(tmp_path):
    import hashlib
    d = mk(tmp_path, "batch_000205", {"f.json": '{"txn_id":"T"}\n'})
    x = hashlib.sha256(open(os.path.join(d, "f.json"), "rb").read()).hexdigest()
    p = plan_batch(d, True, known_hashes={x}, resume_hashes={x})
    assert p["files"][0]["decision"] == "reject"
