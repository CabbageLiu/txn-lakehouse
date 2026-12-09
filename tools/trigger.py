# FILE: tools/trigger.py
"""Pause / resume the file-arrival trigger of the deployed txn_pipeline job, show its state, or wait for a triggered run.
Usage: python tools/trigger.py status|resume|pause|wait [BATCH]   (run from the code/ folder; uses the bundle's deployment state)
resume also makes sure the watched folder exists and stays: on a UC volume an EMPTY folder can disappear, and a trigger
that cannot list its folder never sees new files. An empty `_keep` marker keeps it (land ignores names starting with _).
wait = poll (max 20 minutes) until a run started by FILE_ARRIVAL in the last 30 minutes has finished, then print its result.
wait BATCH also waits until that batch folder has left staging (land moved it). On a slow upload the trigger can fire
between two files: that early run usually finds no _SUCCESS (land: NOT_READY) and lands nothing, so wait keeps polling
for the run that does land it (whichever run that is). If the batch is still in staging 5 minutes after the last run
finished, land held it (or no new run started): wait says so and exits 1. A failed list-runs call (network) is retried, never fatal."""
import json, os, subprocess, sys, tempfile, time


def cli(*args):
    r = subprocess.run(["databricks", *args], capture_output=True, text=True)
    if r.returncode != 0:
        sys.exit(f"databricks {' '.join(args[:2])} failed: {r.stderr.strip()[:500]}")
    return r.stdout


if len(sys.argv) not in (2, 3) or sys.argv[1] not in ("status", "resume", "pause", "wait") or (len(sys.argv) == 3 and sys.argv[1] != "wait"):
    sys.exit(__doc__)
job_id = json.loads(cli("bundle", "summary", "-o", "json"))["resources"]["jobs"]["txn_pipeline"]["id"]
trig = json.loads(cli("jobs", "get", str(job_id), "-o", "json"))["settings"]["trigger"]
if sys.argv[1] == "wait":
    batch = sys.argv[2] if len(sys.argv) == 3 else None
    staging = f"dbfs:{trig['file_arrival']['url'].rstrip('/')}/"
    t_end = time.time() + 20 * 60
    held_polls = 0
    while time.time() < t_end:
        r = subprocess.run(["databricks", "jobs", "list-runs", "--job-id", str(job_id), "--limit", "5", "-o", "json"], capture_output=True, text=True)
        if r.returncode != 0:   # a network hiccup must not end the wait
            print("list-runs failed (network?), retrying in 30 s", flush=True)
            time.sleep(30)
            continue
        runs = json.loads(r.stdout or "[]")
        runs = runs.get("runs", []) if isinstance(runs, dict) else runs
        fa = [x for x in runs if x.get("trigger") == "FILE_ARRIVAL" and x.get("start_time", 0) / 1000 > time.time() - 30 * 60]
        done = [x for x in fa if x.get("state", {}).get("life_cycle_state") in ("TERMINATED", "SKIPPED", "INTERNAL_ERROR")]
        active = [x for x in fa if x not in done]
        still_staged, listed = False, True
        if batch:   # a failed listing (network) counts as "still there", so a hiccup never ends the wait early
            ls = subprocess.run(["databricks", "fs", "ls", staging], capture_output=True, text=True)
            listed = ls.returncode == 0
            still_staged = not listed or batch in ls.stdout.split()
        if fa:
            st = fa[0].get("state", {})
            print(f"run {fa[0]['run_id']} trigger=FILE_ARRIVAL state={st.get('life_cycle_state')} result={st.get('result_state', '-')}"
                  + (f" ({batch} still in staging)" if still_staged else ""), flush=True)
        else:
            print("no FILE_ARRIVAL run yet (the trigger checks about every minute, then waits for files to settle)", flush=True)
        if active:
            held_polls = 0
        if done and not active:
            d, st = done[0], done[0].get("state", {})
            held_polls = held_polls + 1 if (still_staged and listed) else 0   # only a real listing counts
            if not still_staged or held_polls >= 10:   # 10 polls (5 min) after the last run: a new run would have started by now
                print(f"FINISHED run_id={d['run_id']} trigger=FILE_ARRIVAL result={st.get('result_state')} url={d.get('run_page_url', '')}"
                      + (f"\n{batch} is STILL in staging 5 minutes after the last run finished: land held it, or no new run started (check Runs and ops.alerts)" if still_staged else ""))
                sys.exit(0 if st.get("result_state") == "SUCCESS" and not still_staged else 1)
        time.sleep(30)
    sys.exit("timed out after 20 minutes: is the trigger resumed? (python tools/trigger.py status)")
if sys.argv[1] == "resume":
    url = trig["file_arrival"]["url"].rstrip("/")
    cli("fs", "mkdir", "dbfs:" + url)
    with tempfile.NamedTemporaryFile(delete=False) as t:
        pass   # empty file
    try:
        cli("fs", "cp", "--overwrite", t.name, f"dbfs:{url}/_keep")
    finally:
        os.unlink(t.name)
if sys.argv[1] != "status":
    trig["pause_status"] = "UNPAUSED" if sys.argv[1] == "resume" else "PAUSED"
    cli("jobs", "update", "--json", json.dumps({"job_id": int(job_id), "new_settings": {"trigger": trig}}))
    trig = json.loads(cli("jobs", "get", str(job_id), "-o", "json"))["settings"]["trigger"]
print(f"txn_pipeline job_id={job_id} trigger={trig['pause_status']} watching={trig['file_arrival']['url']}")
