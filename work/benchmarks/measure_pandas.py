"""Run the supplied Pandas baseline and emit its measurements into Docker logs."""

import sys

from measure_command import measure


def main() -> int:
    """Run the original analyst script without changing its inputs or options."""
    return measure([
        sys.executable,
        "/home/jovyan/baseline/analyst_promo_report.py",
        *sys.argv[1:],
    ])


if __name__ == "__main__":
    sys.exit(main())
