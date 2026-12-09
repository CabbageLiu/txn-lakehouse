# FILE: tools/upload_batch.py
"""Upload one local batch folder to the staging volume the way a real producer must: data files and _manifest.json
first, the _SUCCESS marker LAST (the land step ignores a batch until _SUCCESS exists).
Usage: python tools/upload_batch.py ../dataset/golden/batch_000900   (needs env CATALOG and PFX)"""
import os, subprocess, sys

if len(sys.argv) != 2 or not os.path.isdir(sys.argv[1]):
    sys.exit(__doc__)
src = sys.argv[1].rstrip("/")
cat, pfx = os.environ.get("CATALOG"), os.environ.get("PFX")
if not cat or not pfx:
    sys.exit("set CATALOG and PFX first (Step 3)")
dst = f"dbfs:/Volumes/{cat}/{pfx}ops/landing_staging/txns/{os.path.basename(src)}"
r = subprocess.run(["databricks", "fs", "mkdir", dst], capture_output=True, text=True)   # fs cp does not create folders
if r.returncode != 0:
    sys.exit(f"mkdir {dst} failed: {r.stderr.strip()[:300]}")
names = sorted(n for n in os.listdir(src) if not n.startswith("."))   # skip hidden files such as Finder's .DS_Store
order = [n for n in names if n != "_SUCCESS"] + [n for n in names if n == "_SUCCESS"]
for n in order:
    r = subprocess.run(["databricks", "fs", "cp", "--overwrite", os.path.join(src, n), f"{dst}/{n}"], capture_output=True, text=True)
    if r.returncode != 0:
        sys.exit(f"upload {n} failed: {r.stderr.strip()[:300]}")
    print(f"uploaded {n} -> {dst}/{n}")
print(f"OK {len(order)} files ({'with' if '_SUCCESS' in names else 'WITHOUT'} _SUCCESS)")
