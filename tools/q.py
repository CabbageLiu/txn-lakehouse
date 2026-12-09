# FILE: tools/q.py
"""Run one SQL statement on your SQL warehouse through the Databricks CLI and print the result as tab-separated text.
Usage:  python tools/q.py "SELECT 1"            (needs env WH = warehouse id; CLI auth from your profile)
        python tools/q.py --metrics "SELECT ..." (also prints files read / pruned from query history)
No token is read or printed here: the `databricks` CLI does the auth."""
import json, os, subprocess, sys, time


def cli(*args, body=None):
    cmd = ["databricks", *args] + (["--json", json.dumps(body)] if body is not None else [])
    r = subprocess.run(cmd, capture_output=True, text=True)
    if r.returncode != 0:
        sys.exit(f"databricks {' '.join(args[:2])} failed: {r.stderr.strip()[:500]}")
    return json.loads(r.stdout or "{}")


def run(sql):
    wh = os.environ.get("WH")
    if not wh:
        sys.exit("set WH=<your SQL warehouse id> first (Step 3: source env.sh)")
    st = cli("api", "post", "/api/2.0/sql/statements", body={"warehouse_id": wh, "statement": sql, "wait_timeout": "10s",   # short server wait, then poll: a cold warehouse never hits the CLI 60 s HTTP timeout
                                                            "on_wait_timeout": "CONTINUE", "disposition": "INLINE", "format": "JSON_ARRAY"})
    while st["status"]["state"] in ("PENDING", "RUNNING"):
        time.sleep(3)
        st = cli("api", "get", f"/api/2.0/sql/statements/{st['statement_id']}")
    if st["status"]["state"] != "SUCCEEDED":
        sys.exit(f"SQL {st['status']['state']}: {st['status'].get('error', {}).get('message', '')[:800]}")
    return st


def show(st):
    cols = [c["name"] for c in st.get("manifest", {}).get("schema", {}).get("columns", [])]
    if cols:
        print("\t".join(cols))
    for row in st.get("result", {}).get("data_array", []) or []:
        print("\t".join("NULL" if v is None else str(v) for v in row))


def metrics(statement_id):
    for _ in range(20):   # query history is eventually consistent: wait up to ~60 s
        h = cli("api", "get", f"/api/2.0/sql/history/queries?include_metrics=true&filter_by.statement_ids={statement_id}")
        res = h.get("res") or []
        m = res[0].get("metrics", {}) if res else {}
        if "read_files_count" in m:
            print(f"read_files_count\t{m.get('read_files_count')}\npruned_files_count\t{m.get('pruned_files_count')}")
            return
        time.sleep(3)
    print("metrics not available yet: open Query history in the UI")


if __name__ == "__main__":
    args = sys.argv[1:]
    want_metrics = "--metrics" in args
    args = [x for x in args if x != "--metrics"]
    if len(args) != 1:
        sys.exit(__doc__)
    s = run(args[0])
    show(s)
    if want_metrics:
        metrics(s["statement_id"])
