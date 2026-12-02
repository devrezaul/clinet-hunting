"""State synchronization and durable hash ledger for GitHub Actions runs."""
from __future__ import annotations

import hashlib
import json
import logging
import os
import shutil
import subprocess
from pathlib import Path
from typing import Any

logger = logging.getLogger(__name__)


def _hash_key(key_type: str, key_value: str) -> str:
    raw = f"{key_type.strip().lower()}:{str(key_value).strip().lower()}".encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


def export_global_hashes(db: Any, path: str | Path) -> int:
    """Export durable key hashes to a line-based file.

    Format: one JSON object per line: {"h":"...", "t":"...", "c":"..."}
    """
    p = Path(path)
    p.parent.mkdir(parents=True, exist_ok=True)
    rows: list[dict[str, str]] = []

    # Prefer global_key_hashes table if present/populated; otherwise derive from store_keys.
    try:
        cur = db._conn.execute(
            "SELECT key_hash, key_type, created_at FROM global_key_hashes ORDER BY key_type, key_hash"
        )
        rows = [dict(r) for r in cur.fetchall()]
    except Exception:
        rows = []

    if not rows:
        try:
            cur = db._conn.execute(
                "SELECT key_type, key_value, created_at FROM store_keys ORDER BY key_type, key_value"
            )
            for r in cur.fetchall():
                kt = str(r["key_type"])
                kv = str(r["key_value"])
                rows.append(
                    {
                        "key_hash": _hash_key(kt, kv),
                        "key_type": kt,
                        "created_at": str(r["created_at"] or ""),
                    }
                )
        except Exception:
            rows = []

    with p.open("w", encoding="utf-8") as fh:
        for r in rows:
            fh.write(json.dumps({"h": r.get("key_hash", ""), "t": r.get("key_type", ""), "c": r.get("created_at", "")}, ensure_ascii=False) + "\n")
    return len(rows)


def load_global_hashes(db: Any, path: str | Path) -> int:
    """Load durable key hashes from a line-based file into global_key_hashes."""
    p = Path(path)
    if not p.exists():
        return 0
    count = 0
    with p.open("r", encoding="utf-8") as fh:
        for line in fh:
            line = line.strip()
            if not line:
                continue
            try:
                obj = json.loads(line)
                key_hash = str(obj.get("h") or obj.get("key_hash") or "").strip()
                key_type = str(obj.get("t") or obj.get("key_type") or "").strip()
                created_at = str(obj.get("c") or obj.get("created_at") or "")
                if not key_hash:
                    continue
            except Exception:
                continue
            try:
                db._conn.execute(
                    """INSERT OR IGNORE INTO global_key_hashes(key_hash, key_type, created_at)
                       VALUES (?, ?, ?)""",
                    (key_hash, key_type, created_at),
                )
                count += 1
            except Exception:
                logger.debug("Failed to load hash line", exc_info=True)
    try:
        db._conn.commit()
    except Exception:
        pass
    return count


def _cfg_get(cfg: Any, name: str, default: str = "") -> str:
    if cfg is None:
        return default
    if isinstance(cfg, dict):
        return str(cfg.get(name, default) or default)
    return str(getattr(cfg, name, default) or default)


def restore_state(db_path: str, config: Any = None) -> bool:
    """Restore DB/hash state from a private state repo if configured.

    Best-effort: returns False when not configured or restore is not possible.
    """
    repo = _cfg_get(config, "STATE_REPO") or os.getenv("STATE_REPO", "")
    token = _cfg_get(config, "STATE_REPO_TOKEN") or os.getenv("STATE_REPO_TOKEN", "")
    state_dir = Path(_cfg_get(config, "STATE_DIR") or os.getenv("STATE_DIR", ".state-repo"))
    if not repo:
        logger.info("State restore skipped: STATE_REPO not configured")
        return False

    try:
        if state_dir.exists():
            shutil.rmtree(state_dir)
        auth_repo = repo
        if token and repo.startswith("https://"):
            auth_repo = repo.replace("https://", f"https://x-access-token:{token}@", 1)
        subprocess.run(
            ["git", "clone", "--depth", "1", auth_repo, str(state_dir)],
            check=True,
            capture_output=True,
            text=True,
        )
        # Restore DB
        src_db = state_dir / "data" / "databases" / Path(db_path).name
        if src_db.exists():
            Path(db_path).parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(src_db, db_path)
        # Restore hash ledger
        src_hash = state_dir / "state" / "store_key_hashes.txt"
        if src_hash.exists():
            dest_hash = Path("state/store_key_hashes.txt")
            dest_hash.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(src_hash, dest_hash)
        return True
    except Exception as exc:
        logger.warning("State restore failed: %s", exc)
        return False


def save_state(db_path: str, config: Any = None) -> bool:
    """Persist DB/hash state to a private state repo if configured.

    Best-effort: returns False when not configured or save is not possible.
    """
    repo = _cfg_get(config, "STATE_REPO") or os.getenv("STATE_REPO", "")
    token = _cfg_get(config, "STATE_REPO_TOKEN") or os.getenv("STATE_REPO_TOKEN", "")
    state_dir = Path(_cfg_get(config, "STATE_DIR") or os.getenv("STATE_DIR", ".state-repo"))
    if not repo:
        logger.info("State save skipped: STATE_REPO not configured")
        return False
    try:
        if not state_dir.exists():
            # try clone; if fails, init
            auth_repo = repo
            if token and repo.startswith("https://"):
                auth_repo = repo.replace("https://", f"https://x-access-token:{token}@", 1)
            try:
                subprocess.run(["git", "clone", "--depth", "1", auth_repo, str(state_dir)], check=True, capture_output=True, text=True)
            except Exception:
                state_dir.mkdir(parents=True, exist_ok=True)
                subprocess.run(["git", "-C", str(state_dir), "init"], check=True, capture_output=True, text=True)
                subprocess.run(["git", "-C", str(state_dir), "remote", "add", "origin", auth_repo], check=False, capture_output=True, text=True)

        # Copy artifacts
        dest_db = state_dir / "data" / "databases" / Path(db_path).name
        dest_db.parent.mkdir(parents=True, exist_ok=True)
        if Path(db_path).exists():
            shutil.copy2(db_path, dest_db)
        src_hash = Path("state/store_key_hashes.txt")
        if src_hash.exists():
            dest_hash = state_dir / "state" / "store_key_hashes.txt"
            dest_hash.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(src_hash, dest_hash)

        subprocess.run(["git", "-C", str(state_dir), "add", "-A"], check=True, capture_output=True, text=True)
        # commit may fail if nothing changed; that's ok
        subprocess.run(["git", "-C", str(state_dir), "commit", "-m", "chore: update client hunting state", "--allow-empty"], check=False, capture_output=True, text=True)
        push = subprocess.run(["git", "-C", str(state_dir), "push", "origin", "HEAD"], check=False, capture_output=True, text=True)
        return push.returncode == 0
    except Exception as exc:
        logger.warning("State save failed: %s", exc)
        return False
