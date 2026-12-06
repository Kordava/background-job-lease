"""Launch the background-job lease demonstration."""

import argparse
import sqlite3
import sys

from demo import DemoError, run_demo


def main() -> int:
    """Run the deterministic two-worker scenario and report runtime failures."""
    parser = argparse.ArgumentParser(
        prog="background-job-lease",
        description="Demonstrate an expired job lease passing to a second worker.",
    )
    parser.add_argument("command", choices=("demo",), help="run the local walkthrough")
    parser.parse_args()
    try:
        run_demo()
    except (DemoError, OSError, sqlite3.Error) as error:
        print(f"background-job-lease: {error}", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
