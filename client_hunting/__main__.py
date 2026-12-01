"""Entry point for ``python -m client_hunting``."""
from __future__ import annotations

import argparse


def main() -> None:
    parser = argparse.ArgumentParser(
        prog="client_hunting",
        description="Facebook Ad Library Client Hunting tool.",
    )
    parser.parse_args()


if __name__ == "__main__":
    main()
