# FILE: tools/make_dataset.py
"""Build the whole tutorial dataset (stdlib only, deterministic: same inputs -> byte-identical files).
Usage: python tools/make_dataset.py --out ../dataset [--as-of 2026-12-09]
--as-of only moves the incremental batches (their events are as-of minus 1 day, late ones minus 6 days), so they stay
inside the DQ window (not future, not older than 400 days). Golden and guard-test dates are fixed (Nov 2026; a far-future
2099 date where a FUTURE_EVENT_TS reject is wanted). The 10M history is NOT a file here: Step 19 generates it on Databricks."""
import argparse, datetime as dt, hashlib, json, os, shutil

ap = argparse.ArgumentParser()
ap.add_argument("--out", required=True)
ap.add_argument("--as-of", default="2026-12-09")
A = ap.parse_args()
OUT = A.out.rstrip("/")
UTC = dt.timezone.utc
T0 = dt.datetime(2026, 11, 1, tzinfo=UTC)
FUTURE = "2099-01-01T00:00:00Z"
iso = lambda d: d.strftime("%Y-%m-%dT%H:%M:%SZ")
tid = lambda n: "T" + f"{n:012d}"
CCY = ["TWD", "TWD", "USD", "JPY", "EUR", "HKD"]


def write(rel, fname, rows):
    d = os.path.join(OUT, rel)
    os.makedirs(d, exist_ok=True)
    with open(os.path.join(d, fname), "w", newline="\n") as f:
        for r in rows:
            f.write((r if isinstance(r, str) else json.dumps(r)) + "\n")


def raw(rel, fname, text):
    d = os.path.join(OUT, rel)
    os.makedirs(d, exist_ok=True)
    with open(os.path.join(d, fname), "w", newline="\n") as f:
        f.write(text)


def manifest(rel, override_rows=None):
    """Producer manifest: name, rows (non-empty lines), sha256 for every data file (names not starting with _ or .)."""
    d = os.path.join(OUT, rel)
    files = []
    for n in sorted(os.listdir(d)):
        if n.startswith(("_", ".")):
            continue
        b = open(os.path.join(d, n), "rb").read()
        rows = sum(1 for ln in b.splitlines() if ln.strip())
        files.append({"name": n, "rows": override_rows if override_rows is not None else rows, "sha256": hashlib.sha256(b).hexdigest()})
    raw(rel, "_manifest.json", json.dumps({"files": files}, indent=1) + "\n")


def success(rel):
    raw(rel, "_SUCCESS", "")


def base(i):
    return dict(txn_id=tid(9_000_000_000 + i), account_id=1 + (i * 13 % 2000), merchant_id=1 + (i * 7 % 50000),
                amount=round(10 + (i * 37 % 9000) / 100, 2), currency=CCY[i % 6],
                event_ts=iso(T0 + dt.timedelta(seconds=i * 259)), version=1)


shutil.rmtree(OUT + "/ref", ignore_errors=True)
for sub in ("golden", "incremental", "guard_tests"):
    shutil.rmtree(os.path.join(OUT, sub), ignore_errors=True)

# ref data
raw("ref", "merchants.csv", "merchant_id,name\n" + "".join(f"{i},merchant_{i}\n" for i in range(1, 50001)))
raw("ref", "merchants_late.csv", "merchant_id,name\n999999,merchant_999999_late_onboarded\n")

# G1: 1000 base rows (19 with one defect each) + 20 exact duplicates, plus a file of 10 rows with amount "abc"
rows = []
for i in range(1000):
    r = base(i)
    if i < 5: r["account_id"] = None            # NULL_ACCOUNT_ID
    elif i < 10: r["amount"] = -r["amount"]     # AMOUNT_NONPOSITIVE
    elif i < 13: r["currency"] = "XXX"          # BAD_CURRENCY
    elif i < 15: r["event_ts"] = FUTURE         # FUTURE_EVENT_TS (fixed far-future date: never goes stale)
    elif i < 17: r["amount"] = 9999999.00       # AMOUNT_OVER_CAP
    elif i < 19: r["merchant_id"] = 999999      # UNKNOWN_MERCHANT (fixed in Step 18 by merchants_late.csv)
    rows.append(r)
    if 100 <= i < 120: rows.append(dict(r))     # exact duplicates
write("golden/batch_000900", "part-00000.json", rows)
write("golden/batch_000900", "part-00001.json", [json.dumps(dict(txn_id=tid(9_000_001_000 + j), account_id=1 + j, merchant_id=1 + j, amount="abc",
                                                                currency="TWD", event_ts=iso(T0 + dt.timedelta(hours=j)), version=1)) for j in range(10)])
manifest("golden/batch_000900"); success("golden/batch_000900")

# G2: 50 replays, 5 version-2 corrections, 5 same-version different payload (ignored), 10 late rows on 2026-10-25
g2 = [base(i) for i in range(200, 250)]
for i in range(300, 305):
    r = base(i); r["version"] = 2; r["amount"] = round(r["amount"] + 1.00, 2); g2.append(r)
for i in range(305, 310):
    r = base(i); r["amount"] = round(r["amount"] + 5.00, 2)
    r["event_ts"] = iso(T0 + dt.timedelta(seconds=i * 259) - dt.timedelta(hours=1)); g2.append(r)
for j in range(10):
    g2.append(dict(txn_id=tid(9_000_002_000 + j), account_id=500 + j, merchant_id=10 + j, amount=25.5 + j, currency="TWD",
                   event_ts=iso(dt.datetime(2026, 10, 25, 12, tzinfo=UTC) + dt.timedelta(minutes=j)), version=1))
write("golden/batch_000901", "part-00000.json", g2)
manifest("golden/batch_000901"); success("golden/batch_000901")

# incremental: dates derived from --as-of (the date fix)
asof = dt.datetime.fromisoformat(A.as_of).replace(tzinfo=UTC)
day = asof - dt.timedelta(days=1)
sid = lambda n: "S" + f"{n:012d}"


def inc(n, ts=None):
    return dict(txn_id=sid(n), account_id=1 + (n * 31 % 2_000_000), merchant_id=1 + (n * 17 % 50000),
                amount=round(1 + (n * 53 % 500000) / 100, 2), currency=CCY[n % 6],
                event_ts=iso(ts or (day + dt.timedelta(seconds=(n * 4) % 86400))), version=1)


b1 = []
for n in range(20000):
    r = inc(n)
    if n % 200 == 7: r["account_id"] = None     # 100 defects = 0.5% (< 1% gate)
    b1.append(r)
write("incremental/batch_000001", "part-00000.json", b1[:10000])
write("incremental/batch_000001", "part-00001.json", b1[10000:])
manifest("incremental/batch_000001"); success("incremental/batch_000001")
upd = []
for n in range(0, 400, 2):                      # 200 corrections (version 2, amount + 1.00) of good batch_000001 rows
    r = inc(n); r["version"] = 2; r["amount"] = round(r["amount"] + 1.00, 2); upd.append(r)
new = [inc(n, (day - dt.timedelta(days=5) + dt.timedelta(seconds=n % 86400)) if n % 100 == 0 else None) for n in range(20000, 30000)]
write("incremental/batch_000002", "part-00000.json", upd)
write("incremental/batch_000002", "part-00001.json", new)   # 10,000 new rows, 100 of them late (event 5 days before the rest)
manifest("incremental/batch_000002"); success("incremental/batch_000002")

# guard tests (fixed dates, ids U...)
uid = lambda n: "U" + f"{n:012d}"
gt = lambda n: dict(txn_id=uid(n), account_id=1 + n % 2000, merchant_id=1 + n % 50000, amount=round(20 + n % 500 / 10, 2),
                    currency=CCY[n % 6], event_ts=iso(dt.datetime(2026, 11, 20, tzinfo=UTC) + dt.timedelta(seconds=n * 30)), version=1)
g1_bad = open(os.path.join(OUT, "golden/batch_000900/part-00001.json"), "rb").read()
raw("guard_tests/batch_000910", "part-00009.json", g1_bad.decode())       # same bytes as a landed G1 file, new name
success("guard_tests/batch_000910")
raw("guard_tests/batch_000911", "part-00000.json", "")                    # 0-byte file
write("guard_tests/batch_000911", "part-00001.json", [gt(n) for n in range(5)])
success("guard_tests/batch_000911")
write("guard_tests/batch_000912", "part 00000.json", [gt(n) for n in range(100, 105)])   # unsafe name (space)
success("guard_tests/batch_000912")
write("guard_tests/batch_000913", "part-00000.json", [gt(n) for n in range(200, 205)])
raw("guard_tests/batch_000913", "_manifest.json", "{not json\n")          # malformed producer manifest
success("guard_tests/batch_000913")
defects = [
    dict(gt(300), amount="abc"),                # RESCUED_DATA (amount is not a number)
    dict(gt(301), txn_id=None),                 # NULL_TXN_ID
    dict(gt(302), account_id=None),             # NULL_ACCOUNT_ID
    dict(gt(303), event_ts=None),               # NULL_EVENT_TS
    dict(gt(304), amount=0),                    # AMOUNT_NONPOSITIVE
    dict(gt(305), currency="USD", amount=60000.00),   # AMOUNT_OVER_CAP (USD cap 50,000)
    dict(gt(306), currency="GBP"),              # BAD_CURRENCY
    dict(gt(307), event_ts=FUTURE),             # FUTURE_EVENT_TS
    dict(gt(308), merchant_id=888888),          # UNKNOWN_MERCHANT (stays unknown)
    dict(gt(309), version=0),                   # BAD_VERSION
    dict(gt(310), event_ts="2020-01-01T00:00:00Z"),   # STALE_EVENT_TS
    dict(gt(311), amount=12.345),               # AMOUNT_PRECISION (sub-cent)
]
write("guard_tests/batch_000914", "part-00000.json", defects + [gt(n) for n in range(1000, 2988)])   # 12 defects + 1,988 good
manifest("guard_tests/batch_000914"); success("guard_tests/batch_000914")
write("guard_tests/batch_000915", "part-00000.json", [gt(n) for n in range(400, 405)])
manifest("guard_tests/batch_000915", override_rows=6)                      # manifest says 6 rows, file has 5
success("guard_tests/batch_000915")

for root, _, files in sorted(os.walk(OUT)):
    for f in sorted(files):
        p = os.path.join(root, f)
        if f.endswith((".json", ".csv")):
            print(f"{os.path.relpath(p, OUT)}\t{sum(1 for ln in open(p, 'rb') if ln.strip())} lines\t{os.path.getsize(p)} bytes")
