"""NFSv3 write-back drill on a single-file export.

Simulates an NFSv3 server whose "disk" is one local file:
  - WRITE(UNSTABLE) lands in an in-memory dirty-block cache only.
  - COMMIT(block range) flushes dirty blocks in [from_block, to_block) to the
    file with one fsync (the sync-to-disk point) and drops them from the cache.
  - /admin/restart simulates a server reboot: uncommitted (UNSTABLE) writes are
    lost and the 8-byte write verifier (writeverf3) is regenerated.

The client side of the drill (/exercise/run) keeps every written block in a
pending map together with the verifier returned by its last WRITE. On flush it
COMMITs the range, compares verifiers, rewrites the latest content of every
still-unconfirmed block whose write verifier is stale, COMMITs again, and only
then releases the blocks the server confirmed as persisted. Blocks outside the
flushed range keep their pre-restart verifier, so a later flush of another
range still recognizes the earlier restart.

Isolation model
---------------
The ordinary NFS service runs on one shared NFSServer backed by DATA_FILE.
Every /exercise/run instead spins up its *own* NFSServer instance with a
private temporary disk file, its own dirty cache/verifier/boot counter and
metrics starting at zero. The drill's in-process HTTP calls carry an
X-Exercise-Id header; a request dependency routes those calls to the drill
instance, while header-less traffic always reaches the shared server. Drills
therefore never touch the ordinary export, its dirty blocks, verifier or
counters, and several drills may run (queued or in parallel) without their
request/fsync accounting or disk contents bleeding into each other.
"""
from __future__ import annotations

import os
import secrets
import tempfile
import threading
from contextlib import asynccontextmanager
from pathlib import Path

import httpx
from fastapi import Depends, FastAPI, HTTPException, Query, Request
from pydantic import BaseModel, Field

BLOCK_SIZE = int(os.environ.get("BLOCK_SIZE", "128"))
DATA_FILE = Path(os.environ.get("DATA_FILE", "data/export.bin"))
MAX_BLOCKS = 1 << 16
STABLE_HOWS = {"UNSTABLE", "DATA_SYNC", "FILE_SYNC"}
EXERCISE_HEADER = "X-Exercise-Id"
EXERCISE_TMP_PREFIX = ".exercise-"


def new_verifier() -> str:
    """NFSv3 writeverf3 is 8 bytes; regenerated on every (re)boot."""
    return secrets.token_hex(8)


class NFSServer:
    """In-memory write-back cache in front of one local file (the disk)."""

    def __init__(self, path: Path, block_size: int) -> None:
        self.path = path
        self.block_size = block_size
        self.dirty: dict[int, bytes] = {}  # uncommitted UNSTABLE writes
        self.verifier = new_verifier()
        self.boot = 1
        # simulator metrics (kept across simulated reboots on purpose)
        self.requests = 0
        self.writes = 0
        self.commits = 0
        self.reads = 0
        self.syncs = 0
        self.lock = threading.Lock()
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.path.touch(exist_ok=True)

    # caller must hold self.lock
    def _flush_blocks(self, blocks: dict[int, bytes]) -> None:
        with open(self.path, "r+b") as f:
            for blk, data in blocks.items():
                f.seek(blk * self.block_size)
                f.write(data)
            f.flush()
            os.fsync(f.fileno())
        self.syncs += 1  # every COMMIT/FILE_SYNC write is one sync-to-disk

    def write(self, block_no: int, data: bytes, stable_how: str) -> dict:
        with self.lock:
            self.requests += 1
            self.writes += 1
            if stable_how == "UNSTABLE":
                self.dirty[block_no] = data
                committed = "UNSTABLE"
            else:  # DATA_SYNC / FILE_SYNC: straight to disk
                self._flush_blocks({block_no: data})
                committed = "FILE_SYNC"
            return {
                "block_no": block_no,
                "committed": committed,
                "verifier": self.verifier,
            }

    def commit(self, from_block: int, to_block: int) -> dict:
        with self.lock:
            self.requests += 1
            self.commits += 1
            in_range = {
                b: d for b, d in self.dirty.items() if from_block <= b < to_block
            }
            persisted = sorted(in_range)
            self._flush_blocks(in_range)  # fsync even when empty: the sync point
            for b in in_range:
                del self.dirty[b]
            return {
                "from_block": from_block,
                "to_block": to_block,
                "persisted": persisted,
                "verifier": self.verifier,
            }

    def read(self, from_block: int, to_block: int) -> bytes:
        with self.lock:
            self.requests += 1
            self.reads += 1
        start = from_block * self.block_size
        length = (to_block - from_block) * self.block_size
        with open(self.path, "rb") as f:
            f.seek(start)
            data = f.read(length)
        return data.ljust(length, b"\x00")  # never-written tail reads as zeros

    def restart(self) -> dict:
        with self.lock:
            dropped = sorted(self.dirty)
            self.dirty.clear()  # uncommitted writes are lost
            self.verifier = new_verifier()  # new boot -> new write verifier
            self.boot += 1
            return {
                "boot": self.boot,
                "verifier": self.verifier,
                "dropped_unstable_blocks": dropped,
            }

    def reset(self) -> dict:
        """Format the disk (truncate export, drop dirty). Not a reboot."""
        with self.lock:
            self.dirty.clear()
            with open(self.path, "wb"):
                pass
            return {"truncated": True, "verifier": self.verifier}

    def stats(self) -> dict:
        with self.lock:
            return {
                "boot": self.boot,
                "verifier": self.verifier,
                "block_size": self.block_size,
                "data_file": str(self.path),
                "requests": self.requests,
                "writes": self.writes,
                "commits": self.commits,
                "reads": self.reads,
                "syncs": self.syncs,
                "dirty_blocks": sorted(self.dirty),
            }


# Ordinary NFS traffic uses this shared server; drills get private instances.
server = NFSServer(DATA_FILE, BLOCK_SIZE)

# exercise id -> private NFSServer instance (one entry per running drill)
exercise_servers: dict[str, NFSServer] = {}
exercise_registry_lock = threading.Lock()


def resolve_server(request: Request) -> NFSServer:
    """Route drill traffic (X-Exercise-Id) to its private instance; everything
    else goes to the shared ordinary server."""
    ex_id = request.headers.get(EXERCISE_HEADER)
    if ex_id is not None:
        with exercise_registry_lock:
            ex_server = exercise_servers.get(ex_id)
        if ex_server is None:
            raise HTTPException(404, "unknown or already finished exercise id")
        return ex_server
    return server


@asynccontextmanager
async def lifespan(_app: FastAPI):
    # Sweep private drill disks left behind by a process that died mid-drill.
    for leftover in DATA_FILE.parent.glob(f"{EXERCISE_TMP_PREFIX}*.bin"):
        try:
            leftover.unlink()
        except OSError:
            pass
    yield


app = FastAPI(
    title="NFSv3 write-back drill (single-file export)", lifespan=lifespan
)


class WriteReq(BaseModel):
    block_no: int = Field(ge=0, lt=MAX_BLOCKS)
    data_hex: str
    stable_how: str = "UNSTABLE"


class CommitReq(BaseModel):
    from_block: int = Field(ge=0)
    to_block: int = Field(gt=0, le=MAX_BLOCKS)


@app.get("/")
def index() -> dict:
    return {
        "service": "NFSv3 write-back drill",
        "export": str(server.path),
        "block_size": server.block_size,
        "endpoints": [
            "POST /nfs/write",
            "POST /nfs/commit",
            "GET  /nfs/read",
            "POST /admin/restart",
            "POST /admin/reset",
            "GET  /stats",
            "POST /exercise/run",
        ],
    }


@app.post("/nfs/write")
def nfs_write(req: WriteReq, srv: NFSServer = Depends(resolve_server)) -> dict:
    if req.stable_how not in STABLE_HOWS:
        raise HTTPException(422, f"stable_how must be one of {sorted(STABLE_HOWS)}")
    try:
        data = bytes.fromhex(req.data_hex)
    except ValueError:
        raise HTTPException(422, "data_hex is not valid hex")
    if len(data) != srv.block_size:
        raise HTTPException(
            422,
            f"fixed-size blocks only: need {srv.block_size} bytes, "
            f"got {len(data)}",
        )
    return srv.write(req.block_no, data, req.stable_how)


@app.post("/nfs/commit")
def nfs_commit(req: CommitReq, srv: NFSServer = Depends(resolve_server)) -> dict:
    if req.from_block >= req.to_block:
        raise HTTPException(422, "from_block must be < to_block")
    return srv.commit(req.from_block, req.to_block)


@app.get("/nfs/read")
def nfs_read(
    from_block: int = Query(ge=0),
    to_block: int = Query(gt=0, le=MAX_BLOCKS),
    srv: NFSServer = Depends(resolve_server),
) -> dict:
    if from_block >= to_block:
        raise HTTPException(422, "from_block must be < to_block")
    data = srv.read(from_block, to_block)
    return {"from_block": from_block, "to_block": to_block, "data_hex": data.hex()}


@app.post("/admin/restart")
def admin_restart(srv: NFSServer = Depends(resolve_server)) -> dict:
    return srv.restart()


@app.post("/admin/reset")
def admin_reset(srv: NFSServer = Depends(resolve_server)) -> dict:
    return srv.reset()


@app.get("/stats")
def get_stats(srv: NFSServer = Depends(resolve_server)) -> dict:
    return srv.stats()


@app.post("/exercise/run")
async def exercise_run(
    fail_after: str | None = Query(
        default=None,
        pattern="^restart$",
        description="test hook: fail the drill right after the simulated restart",
    ),
) -> dict:
    """Full drill on an isolated private disk: write /docs as fixed-size blocks
    (UNSTABLE), simulate a server restart, then flush in two block-range
    segments, rewriting whatever the restart lost, and read the disk back for
    verification. Never touches the shared ordinary export."""
    ex_id = secrets.token_hex(8)
    # Private disk lives next to the real export (same volume in the container)
    # and is always removed when the drill finishes, even on failure.
    tmp_fd, tmp_name = tempfile.mkstemp(
        dir=DATA_FILE.parent, prefix=EXERCISE_TMP_PREFIX, suffix=".bin"
    )
    os.close(tmp_fd)
    tmp_path = Path(tmp_name)
    ex_server = NFSServer(tmp_path, BLOCK_SIZE)  # fresh empty disk, zero counters
    with exercise_registry_lock:
        exercise_servers[ex_id] = ex_server
    headers = {EXERCISE_HEADER: ex_id}

    try:
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(
            transport=transport, base_url="http://nfsdrill", headers=headers
        ) as c:
            stats0 = (await c.get("/stats")).json()

            # 1. fetch /docs and write it as fixed-size UNSTABLE blocks
            src = (await c.get("/docs")).content
            n = max(2, -(-len(src) // BLOCK_SIZE))  # ceil, at least 2 blocks
            src_padded = src.ljust(n * BLOCK_SIZE, b"\x00")
            pending: dict[int, dict] = {}  # block_no -> {data, verifier}
            for i in range(n):
                blk = src_padded[i * BLOCK_SIZE : (i + 1) * BLOCK_SIZE]
                w = (
                    await c.post(
                        "/nfs/write",
                        json={
                            "block_no": i,
                            "data_hex": blk.hex(),
                            "stable_how": "UNSTABLE",
                        },
                    )
                ).json()
                pending[i] = {"data": blk, "verifier": w["verifier"]}
            verifier_before = pending[0]["verifier"]

            # 2. simulate server restart: unstable writes lost, verifier changes
            rst = (await c.post("/admin/restart")).json()
            verifier_after = rst["verifier"]

            if fail_after == "restart":
                # Test hook: emulate the drill process dying mid-flight. The
                # finally block still unregisters the instance and removes the
                # private disk; the ordinary server is never involved.
                raise HTTPException(
                    500, "injected drill failure after simulated restart"
                )

            # 3. flush in two block-range segments
            mid = n // 2
            segments = [(0, mid), (mid, n)]
            known_verifier = verifier_before  # verifier the client last believed
            seg_reports = []
            rewritten_all: list[int] = []
            released_all: list[int] = []
            for a, b in segments:
                c1 = (
                    await c.post(
                        "/nfs/commit", json={"from_block": a, "to_block": b}
                    )
                ).json()
                commit_verifier = c1["verifier"]
                verifier_changed = commit_verifier != known_verifier
                known_verifier = commit_verifier
                # blocks still unconfirmed whose write verifier is stale
                stale = [
                    i
                    for i in range(a, b)
                    if i in pending and pending[i]["verifier"] != commit_verifier
                ]
                for i in stale:  # rewrite latest content of each stale block
                    w = (
                        await c.post(
                            "/nfs/write",
                            json={
                                "block_no": i,
                                "data_hex": pending[i]["data"].hex(),
                                "stable_how": "UNSTABLE",
                            },
                        )
                    ).json()
                    pending[i]["verifier"] = w["verifier"]
                c2 = (
                    await c.post(
                        "/nfs/commit", json={"from_block": a, "to_block": b}
                    )
                ).json()
                persisted = sorted(c2["persisted"])
                # release only blocks this flush confirmed as persisted
                released = sorted(i for i in persisted if i in pending)
                for i in released:
                    del pending[i]
                rewritten_all.extend(stale)
                released_all.extend(released)
                if verifier_changed:
                    note = (
                        "commit verifier changed -> restart detected at flush "
                        "time; rewrote every unconfirmed block in range"
                    )
                elif stale:
                    note = (
                        "commit verifier unchanged, but pending blocks still "
                        "carried the pre-restart write verifier -> rewrote them"
                    )
                else:
                    note = "no rewrite needed"
                seg_reports.append(
                    {
                        "range": [a, b],
                        "commit_verifier_changed": verifier_changed,
                        "rewritten": stale,
                        "released": released,
                        "pending_after": sorted(pending),
                        "note": note,
                    }
                )

            # 4. read the disk back and verify against the source
            rd = (
                await c.get(
                    "/nfs/read", params={"from_block": 0, "to_block": n}
                )
            ).json()
            disk = bytes.fromhex(rd["data_hex"])
            mismatch_at = next(
                (k for k in range(len(src_padded)) if disk[k] != src_padded[k]),
                None,
            )
            stats1 = (await c.get("/stats")).json()
    finally:
        with exercise_registry_lock:
            exercise_servers.pop(ex_id, None)
        try:
            tmp_path.unlink()
        except OSError:
            pass

    return {
        "source": "/docs",
        "source_bytes": len(src),
        "block_size": BLOCK_SIZE,
        "blocks_total": n,
        "write_verifier": {
            "before_restart": verifier_before,
            "after_restart": verifier_after,
        },
        "restart": {
            "boot": rst["boot"],
            "dropped_unstable_blocks": rst["dropped_unstable_blocks"],
        },
        "segments": seg_reports,
        "rewritten_blocks": rewritten_all,
        "released_blocks": released_all,
        # Counters come from this drill's private instance, so they reflect
        # only this run even when drills overlap.
        "server_requests": stats1["requests"] - stats0["requests"],
        "request_breakdown": {
            "writes": stats1["writes"] - stats0["writes"],
            "commits": stats1["commits"] - stats0["commits"],
            "reads": stats1["reads"] - stats0["reads"],
        },
        "syncs": stats1["syncs"] - stats0["syncs"],
        "disk_matches_source": mismatch_at is None,
        "first_mismatch_offset": mismatch_at,
        "client_pending_after": sorted(pending),
        "server_dirty_after": stats1["dirty_blocks"],
    }
