# FILE: tools/quota.py
"""Preflight: is there room for this build's 7 Unity Catalog volumes?
Usage:  python tools/quota.py     (needs env WH like q.py, and CATALOG and PFX from env.sh; read-only)
Free Edition allows 50 volumes per metastore (all catalogs together). Databricks keeps counting volumes you drop (in
the proof account the counter did not go down after 28 drops), so two numbers matter: the live count (what exists
now) and Databricks' own counter (in that account it kept counting dropped volumes). New volumes are refused when it is full.
If your prefix already has its 7 volumes (a re-run), nothing new is created and the check passes.
You need 7 free: the check fails when Databricks counts more than 43 (limit 50 minus 7).
Exit code 1 = not enough room."""
import datetime, os, sys
from q import cli, run

NEED = 7   # landing_staging, landing, landing_hist, rejected, archive, chk, refdata
catalog, pfx = os.environ.get("CATALOG", ""), os.environ.get("PFX", "")
rows = run("SELECT volume_catalog, volume_schema, count(*) FROM system.information_schema.volumes GROUP BY 1, 2 ORDER BY 1, 2").get("result", {}).get("data_array") or []
live = sum(int(n) for _, _, n in rows)
mine = sum(int(n) for c, s, n in rows if c == catalog and s == f"{pfx}ops")
quotas, token = [], ""
while True:   # the list can span several pages
    page = cli("api", "get", "/api/2.1/unity-catalog/resource-quotas/all-resource-quotas" + (f"?page_token={token}" if token else ""))
    quotas += page.get("quotas", [])
    token = page.get("next_page_token", "")
    if not token:
        break
vq = next((q for q in quotas if q["quota_name"] == "volume-quota" and q["parent_securable_type"] == "METASTORE"), None)
limit = int(vq["quota_limit"]) if vq else 50
counted = max(live, int(vq["quota_count"])) if vq else live
by_cat = {}
for c, _, n in rows:
    by_cat[c] = by_cat.get(c, 0) + int(n)
print(f"volumes that exist now (live, whole metastore): {live}   ({', '.join(f'{c} {n}' for c, n in by_cat.items())})")
if vq:
    when = datetime.datetime.fromtimestamp(vq["last_refreshed_at"] / 1000).strftime("%Y-%m-%d %H:%M")
    print(f"counted by Databricks (can include volumes you dropped): {vq['quota_count']}   (refreshed {when})")
else:
    print("Databricks' volume counter is not available: the result below uses the live count only")
print(f"volume limit: {limit}   free for new volumes: {max(limit - counted, 0)}")
need = max(NEED - mine, 0)
print(f"prefix {pfx} already has {mine} of its {NEED} volumes: this build needs {need} new volumes")
if need and limit - counted < need:
    print("RESULT: NOT ENOUGH ROOM. Stop. Make a new Free Edition account with a different email (new metastore, counter 0)")
    print("        and start again at Step 1. Or wait until 'counted by Databricks' is 43 or less (check once a day). Never drop volumes.")
    sys.exit(1)
print("RESULT: OK")
