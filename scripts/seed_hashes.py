"""Seed state/store_key_hashes.txt from an existing client hunting database."""
from __future__ import annotations

import argparse
from pathlib import Path

from client_hunting.database import ClientHuntingDB
from client_hunting.state_sync import export_global_hashes


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--db", default="data/databases/client_hunting.db")
    ap.add_argument("--out", default="state/store_key_hashes.txt")
    args = ap.parse_args()
    db = ClientHuntingDB(db_path=args.db)
    try:
        n = export_global_hashes(db, Path(args.out))
        print(f"exported {n} hashes -> {args.out}")
    finally:
        db.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
