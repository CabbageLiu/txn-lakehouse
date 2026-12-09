# FILE: src/txn/guard.py
"""Staging -> landing guard (pure python; works on /Volumes POSIX paths and local dirs).
plan_batch() decides; the job step does the moves and table writes."""
import gzip, hashlib, json, os, re

MARKER, PRODUCER_MANIFEST = "_SUCCESS", "_manifest.json"
SAFE_NAME = re.compile(r"^[A-Za-z0-9._-]+$")
BATCH_NAME = re.compile(r"^batch_\d{6}$")


def file_facts(path):
    """size, sha256 of the stored bytes, rows = non-empty lines (gz decompressed). error set if unreadable."""
    h, size = hashlib.sha256(), 0
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk); size += len(chunk)
    rows, err = 0, None
    try:
        opener = gzip.open if path.endswith(".gz") else open
        with opener(path, "rb") as f:
            for line in f:
                if line.strip():
                    rows += 1
    except (OSError, EOFError, gzip.BadGzipFile) as e:
        err = f"corrupt: {type(e).__name__}: {str(e)[:120]}"
    return {"name": os.path.basename(path), "path": path, "size": size, "sha256": h.hexdigest(), "rows": rows, "error": err}


def _data_files(d):
    return sorted(n for n in os.listdir(d) if not n.startswith(("_", ".")) and os.path.isfile(os.path.join(d, n)))


def plan_batch(staging_dir, landing_exists, known_hashes, require_success=True, require_manifest=False, max_file_bytes=None, resume_hashes=frozenset()):
    """Return {action: SKIP|NOT_READY|HOLD|LAND, reason, files[], alerts[(severity, code, detail)], manifest}.
    HOLD = leave batch in staging, alert ERROR (whole batch, never a partial load)."""
    batch = os.path.basename(staging_dir.rstrip("/"))
    out = {"batch": batch, "action": "LAND", "reason": "", "files": [], "alerts": [], "manifest": "absent"}
    names = os.listdir(staging_dir)
    if require_success and MARKER not in names:
        out.update(action="NOT_READY", reason="no _SUCCESS marker (producer still writing)"); return out
    facts = []

    def hold(code, detail):
        out.update(action="HOLD", reason=detail); out["alerts"].append(("ERROR", code, f"{batch}: {detail}"))
        out["files"] = [dict(f, decision="hold", reason=code.lower()) for f in facts]
        return out

    bad_names = ([batch] if not BATCH_NAME.match(batch) else []) + [n for n in names if not SAFE_NAME.match(n)]
    if bad_names:   # review B N2: producer-controlled names must never reach SQL / paths unchecked
        return hold("BAD_FILE_NAME", f"unsafe batch/file names: {bad_names[:10]}")
    try:
        facts = [file_facts(os.path.join(staging_dir, n)) for n in _data_files(staging_dir)]
    except Exception as e:   # vanished / unreadable file: hold this batch, never crash the land step
        return hold("FILE_UNREADABLE", f"{type(e).__name__}: {str(e)[:160]}")
    if landing_exists:
        # review C C1: a zero-byte file is always a reject; it is never "new content" of an interrupted / seen batch
        new = [f["name"] for f in facts if f["size"] != 0 and f["sha256"] not in known_hashes and f["sha256"] not in resume_hashes]
        if new:
            return hold("OVERWRITE_ATTEMPT", f"batch already landed but staging has different content: {new}")
        # review B N1: files with an open 'landing' intent row were planned before an interrupted land -> finish the move
        # review C C2: resume must not bypass sha dedup (already known, or a twin file with the same sha in this plan)
        resumed = set()
        for f in facts:
            if f["size"] == 0:
                d = dict(f, decision="reject", reason="empty_file")
            elif f["sha256"] in resume_hashes and f["sha256"] not in known_hashes and f["sha256"] not in resumed:
                d = dict(f, decision="land", reason="resume"); resumed.add(f["sha256"])
            else:
                d = dict(f, decision="reject", reason="already_landed" if f["sha256"] in known_hashes else "duplicate_sha256")
            out["files"].append(d)
        if any(f["decision"] == "land" for f in out["files"]):
            out.update(action="LAND", reason="resume interrupted land")
        else:
            out.update(action="SKIP", reason="batch already landed (same content)")
        return out
    bad = [f for f in facts if f["error"]]
    if bad:
        return hold("CORRUPT_FILE", "; ".join(f"{f['name']} {f['error']}" for f in bad))
    if max_file_bytes:
        big = [f["name"] for f in facts if f["size"] > max_file_bytes]
        if big:
            return hold("FILE_TOO_LARGE", f"{big} > {max_file_bytes} bytes")
    if PRODUCER_MANIFEST in names:
        try:
            exp = {str(e["name"]): e for e in json.load(open(os.path.join(staging_dir, PRODUCER_MANIFEST)))["files"]}
            for e in exp.values():
                if "rows" in e:
                    int(e["rows"])
        except Exception as e:   # malformed producer manifest: hold this batch only (no poison file)
            return hold("MANIFEST_INVALID", f"{type(e).__name__}: {str(e)[:160]}")
        got = {f["name"]: f for f in facts}
        probs = [f"missing {n}" for n in sorted(set(exp) - set(got))] + [f"unexpected {n}" for n in sorted(set(got) - set(exp))]
        for n in sorted(set(exp) & set(got)):
            e, g = exp[n], got[n]
            if "rows" in e and int(e["rows"]) != g["rows"]:
                probs.append(f"{n} rows {g['rows']} != {e['rows']}")
            if e.get("sha256") and e["sha256"] != g["sha256"]:
                probs.append(f"{n} sha256 mismatch")
        if probs:
            out["manifest"] = "mismatch"
            return hold("MANIFEST_MISMATCH", "; ".join(probs))
        out["manifest"] = "match"
    elif require_manifest:
        return hold("MANIFEST_MISSING", "producer _manifest.json required but absent")
    seen = set(known_hashes)
    for f in facts:
        if f["size"] == 0:
            d = dict(f, decision="reject", reason="empty_file")
        elif f["sha256"] in seen:
            d = dict(f, decision="reject", reason="duplicate_sha256")
            out["alerts"].append(("WARN", "DUPLICATE_FILE", f"{batch}/{f['name']} sha256 {f['sha256'][:12]} already landed"))
        else:
            d = dict(f, decision="land", reason="")
            seen.add(f["sha256"])
        out["files"].append(d)
    return out


def batch_seen(batch, manifest_batches, landing_dir, archive_dir):
    """A batch name counts as already landed if the manifest has it (landing/landed/ingested/archived) or its folder
    exists under landing OR archive (archive removes the landing folder, so isdir(landing) alone forgets it)."""
    return (batch in manifest_batches or os.path.isdir(os.path.join(landing_dir, batch))
            or os.path.isdir(os.path.join(archive_dir, batch)))


def reconcile_decision(dst_exists, src_exists):
    """For a manifest row left in status 'landing' by a crashed land step."""
    if dst_exists:
        return "landed"      # move finished before the crash
    if src_exists:
        return "resume"      # move never happened: keep the intent row, plan_batch finishes the move (review B N1)
    return "lost"            # neither copy: ERROR, needs a human
