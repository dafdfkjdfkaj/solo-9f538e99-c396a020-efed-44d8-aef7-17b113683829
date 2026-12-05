#!/usr/bin/env bash
# Self-test: run the drill against a live server and assert the outcome,
# including two overlapping drills, ordinary-traffic isolation and a
# mid-drill failure followed by a clean rerun.
# Usage: BASE=http://127.0.0.1:8000 ./scripts/selftest.sh
set -euo pipefail
BASE="${BASE:-http://127.0.0.1:8000}"

echo "== POST $BASE/exercise/run =="
resp=$(curl -sS -X POST "$BASE/exercise/run")
echo "$resp" | python3 -m json.tool

echo "$resp" | python3 -c '
import json, sys
r = json.load(sys.stdin)
assert r["disk_matches_source"], "disk content does not match /docs"
assert not r["client_pending_after"], "client still has pending blocks"
assert not r["server_dirty_after"], "server still has dirty blocks"
assert len(r["segments"]) == 2, "expected two flush segments"
assert r["segments"][0]["commit_verifier_changed"], "seg1 must see verifier change"
assert r["segments"][1]["rewritten"], "seg2 must still rewrite pre-restart blocks"
print("SELFTEST OK: restart survived, two-segment flush rewrote and persisted all blocks")
'

echo "== isolation: ordinary traffic vs. overlapping drills =="
BASE="$BASE" python3 - <<'PY'
import json
import os
import threading

import httpx

BASE = os.environ["BASE"]
BLOCK = 128
failures = []


def check(cond, msg):
    if not cond:
        failures.append(msg)
    print(("  OK: " if cond else "  FAIL: ") + msg)


def blk(fill):
    return (bytes([fill]) * BLOCK).hex()


with httpx.Client(base_url=BASE, timeout=30) as cli:
    # ordinary UNSTABLE block and an already-persisted one
    cli.post("/nfs/write", json={"block_no": 100, "data_hex": blk(0xAA),
                                 "stable_how": "UNSTABLE"}).raise_for_status()
    cli.post("/nfs/write", json={"block_no": 101, "data_hex": blk(0xBB),
                                 "stable_how": "FILE_SYNC"}).raise_for_status()
    ordinary_verifier = cli.get("/stats").json()["verifier"]
    snap = cli.get("/stats").json()

# two drills fired in parallel
results = {}
barrier = threading.Barrier(2)


def drill(idx):
    with httpx.Client(base_url=BASE, timeout=60) as c:
        barrier.wait()
        results[idx] = c.post("/exercise/run")


ts = [threading.Thread(target=drill, args=(i,)) for i in (1, 2)]
for t in ts:
    t.start()
# ordinary writes while both drills run
with httpx.Client(base_url=BASE, timeout=30) as cli:
    for b, fill in ((200, 0xCC), (201, 0xDD)):
        rr = cli.post("/nfs/write", json={"block_no": b, "data_hex": blk(fill),
                                          "stable_how": "UNSTABLE"})
        check(rr.status_code == 200, f"ordinary write {b} served during drills")
for t in ts:
    t.join()

bodies = []
for idx in sorted(results):
    r = results[idx]
    check(r.status_code == 200, f"overlapping drill {idx} completed")
    body = r.json()
    bodies.append(body)
    check(body["disk_matches_source"], f"drill {idx} verified its own disk")
    check(body["syncs"] == 4, f"drill {idx} reports only its own 4 fsyncs")
    check(body["request_breakdown"]["writes"] == 2 * body["blocks_total"],
          f"drill {idx} counts only its own writes")
    check(body["server_dirty_after"] == [], f"drill {idx} leaves a clean drill cache")
check(bodies[0]["write_verifier"]["after_restart"]
      != bodies[1]["write_verifier"]["after_restart"],
      "the two drills used independent verifiers")

with httpx.Client(base_url=BASE, timeout=30) as cli:
    after = cli.get("/stats").json()
    check(after["verifier"] == ordinary_verifier, "ordinary verifier never rotated")
    check(after["dirty_blocks"] == [100, 200, 201],
          f"ordinary dirty blocks intact: {after['dirty_blocks']}")
    check(after["requests"] == snap["requests"] + 2,
          "ordinary counters only reflect ordinary traffic")
    rd = cli.get("/nfs/read", params={"from_block": 101, "to_block": 102}).json()
    check(rd["data_hex"] == blk(0xBB), "ordinary persisted block 101 still reads back")

    # mid-drill failure, then a rerun that starts from an empty private disk
    pre = cli.get("/stats").json()
    fr = cli.post("/exercise/run", params={"fail_after": "restart"})
    check(fr.status_code == 500, "injected mid-drill failure returns 500")
    rerun = cli.post("/exercise/run").json()
    check(rerun["disk_matches_source"] and rerun["syncs"] == 4,
          "rerun after failure succeeds with its own clean counters")
    post = cli.get("/stats").json()
    check(post == pre, "failed and rerun drills leave ordinary stats untouched")
    rd = cli.get("/nfs/read", params={"from_block": 101, "to_block": 102}).json()
    check(rd["data_hex"] == blk(0xBB), "ordinary block 101 survives the failure cycle")

if failures:
    raise SystemExit("ISOLATION SELFTEST FAILED: " + "; ".join(failures))
print("ISOLATION SELFTEST OK")
PY
