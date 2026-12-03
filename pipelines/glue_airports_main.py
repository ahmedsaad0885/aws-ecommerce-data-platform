"""Glue job entry. Uploaded to s3://<lake>/glue-scripts/airports_mega.py.

Glue executes this file as ``__main__``. The library zip holds
``glue_airports`` and ``airports_gold``, which is what the workers import.
"""

from __future__ import annotations


def main() -> None:
    try:
        from pipelines.glue_airports import run_job
    except ImportError:
        from glue_airports import run_job

    run_job()


if __name__ == "__main__":
    main()
