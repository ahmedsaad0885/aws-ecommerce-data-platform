"""Glue Python shell entry for one airport operating day.

Glue runs this file. It generates the four mega event streams for one date
and uploads them to the dev lake. It deletes only that date's four prefixes
before the upload. Reference tables, gold, orders, and every other day stay
where they are.

``--operating_date`` is ``YYYY-MM-DD`` or ``auto``. Omitted and ``auto`` both
mean yesterday in UTC. The daily state machine does not pass ``auto``. It
passes the same concrete date to this job and to the gold job.
"""

from __future__ import annotations

import re
import sys
import tempfile
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

BUCKET = "ecom-737334244495-dev-lake"
ACCOUNT = "737334244495"
REGION = "eu-north-1"
LIBRARY_KEY = "glue-scripts/airports_generate_day_lib.zip"
_LIBRARY_FILE: str | None = None
SEED = 42
EVENT_STREAMS = (
    "passenger_events",
    "flight_events",
    "fuel_records",
    "weather_reports",
)
PART_RE = re.compile(r"^part-\d{5}\.ndjson$")
_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")


def add_library_zip(path: str) -> None:
    """Put the packaged library zip on ``sys.path`` so ``pipelines`` can be imported."""
    if path not in sys.path:
        sys.path.insert(0, path)


def _s3_client():
    import boto3
    from botocore.config import Config

    return boto3.client(
        "s3",
        region_name=REGION,
        config=Config(retries={"mode": "adaptive", "total_max_attempts": 5}),
    )


def ensure_library(client=None) -> None:
    """Make ``pipelines`` importable.

    A Glue Spark job adds a ``.zip`` from ``--extra-py-files`` to the path.
    A Python shell job does not. Python 3.9 shell jobs accept ``.whl`` or
    ``.egg`` there, and ``.egg`` is rejected on 3.9. This job keeps the zip
    the role is already allowed to read, downloads that object, and imports
    from the zip. Local runs already have the repository on the path, so
    they do not download anything.
    """
    global _LIBRARY_FILE
    try:
        import pipelines  # noqa: F401
        return
    except ModuleNotFoundError as exc:
        if exc.name != "pipelines":
            raise
    if client is None:
        client = _s3_client()
    handle = tempfile.NamedTemporaryFile(prefix="airports-lib-", suffix=".zip", delete=False)
    handle.close()
    client.download_file(
        BUCKET,
        LIBRARY_KEY,
        handle.name,
        ExtraArgs={"ExpectedBucketOwner": ACCOUNT},
    )
    _LIBRARY_FILE = handle.name
    add_library_zip(handle.name)


ensure_library()

from pipelines.datasets.airports import (  # noqa: E402
    airport_params,
    day_index_for_date,
    write_partitioned_airports,
)


def resolve_operating_date(raw: str | None, *, today: date | None = None) -> str:
    """Return the operating day this run will build.

    ``None``, ``""``, and ``auto`` are yesterday in UTC. Any other value must
    be ``YYYY-MM-DD`` on or after 2026-04-01, inside the rolling window.
    """
    if raw is None or raw.strip() == "" or raw.strip() == "auto":
        current = today if today is not None else datetime.now(timezone.utc).date()
        text = (current - timedelta(days=1)).isoformat()
    else:
        text = raw.strip()
        if not _DATE_RE.fullmatch(text):
            raise ValueError(f"operating_date must be YYYY-MM-DD or auto, got {raw!r}")
    day_index_for_date(airport_params("mega", SEED), text)
    return text


def parse_operating_date(argv: list[str]) -> str | None:
    """Read ``--operating_date`` from Glue's argv. Missing means auto."""
    found = None
    index = 0
    while index < len(argv):
        arg = argv[index]
        if arg == "--operating_date" and index + 1 < len(argv):
            found = argv[index + 1]
            index += 2
            continue
        if arg.startswith("--operating_date="):
            found = arg.split("=", 1)[1]
            index += 1
            continue
        index += 1
    return found


def event_prefix(stream: str, day: str) -> str:
    """One Hive day folder. ``day`` is a concrete date, never ``auto``."""
    if stream not in EVENT_STREAMS:
        raise ValueError(f"unknown event stream {stream!r}")
    if not _DATE_RE.fullmatch(day):
        raise ValueError(f"operating day must be YYYY-MM-DD, got {day!r}")
    day_index_for_date(airport_params("mega", SEED), day)
    return f"raw/airports/{stream}/dt={day}/"


def check_event_prefix(prefix: str) -> str:
    """Refuse every prefix except one of the four day folders. Returns the date."""
    for stream in EVENT_STREAMS:
        marker = f"raw/airports/{stream}/dt="
        if prefix.startswith(marker) and prefix.endswith("/"):
            day = prefix[len(marker) : -1]
            if prefix == event_prefix(stream, day):
                return day
    raise ValueError(f"refusing prefix outside one airport day: {prefix}")


def object_key(prefix: str, name: str) -> str:
    """Object key for one NDJSON part under a checked day prefix."""
    check_event_prefix(prefix)
    if not PART_RE.fullmatch(name):
        raise ValueError(f"refusing object name {name!r}")
    return prefix + name


def local_parts(directory: Path) -> list[Path]:
    """NDJSON parts in one day folder. Anything else is refused."""
    if not directory.is_dir():
        raise ValueError(f"missing directory {directory}")
    parts: list[Path] = []
    unexpected: list[str] = []
    for path in sorted(directory.iterdir()):
        if path.is_file() and PART_RE.fullmatch(path.name):
            parts.append(path)
        else:
            unexpected.append(path.name + ("/" if path.is_dir() else ""))
    if unexpected:
        raise ValueError(f"unexpected files in {directory}: {unexpected}")
    if not parts:
        raise ValueError(f"no ndjson parts in {directory}")
    return parts


def _check_listed_key(prefix: str, key: str) -> None:
    if not key.startswith(prefix):
        raise ValueError(f"refusing key outside {prefix}: {key}")
    rest = key[len(prefix) :]
    if rest == "":
        return
    if "/" in rest or not PART_RE.fullmatch(rest):
        raise ValueError(f"refusing key outside one day part: {key}")


def delete_prefix(client, prefix: str) -> int:
    """Delete objects under one checked day prefix. Returns how many were deleted."""
    check_event_prefix(prefix)
    paginator = client.get_paginator("list_objects_v2")
    batch: list[dict[str, str]] = []
    deleted = 0
    for page in paginator.paginate(
        Bucket=BUCKET,
        Prefix=prefix,
        ExpectedBucketOwner=ACCOUNT,
    ):
        for item in page.get("Contents", []):
            key = item["Key"]
            _check_listed_key(prefix, key)
            batch.append({"Key": key})
            if len(batch) == 1000:
                _delete_batch(client, batch)
                deleted += len(batch)
                batch = []
    if batch:
        _delete_batch(client, batch)
        deleted += len(batch)
    return deleted


def _delete_batch(client, batch: list[dict[str, str]]) -> None:
    client.delete_objects(
        Bucket=BUCKET,
        Delete={"Objects": batch, "Quiet": True},
        ExpectedBucketOwner=ACCOUNT,
    )


def upload_file(client, path: Path, key: str) -> None:
    """Upload one part with SSE-S3. The key's prefix was already checked."""
    prefix = key.rsplit("/", 1)[0] + "/"
    if object_key(prefix, key.rsplit("/", 1)[1]) != key:
        raise ValueError(f"refusing key {key}")
    client.upload_file(
        str(path),
        BUCKET,
        key,
        ExtraArgs={
            "ServerSideEncryption": "AES256",
            "ExpectedBucketOwner": ACCOUNT,
        },
    )


def upload_day(client, source: Path, day: str) -> dict[str, int]:
    """Replace the four day prefixes with the local parts. Returns part counts."""
    counts: dict[str, int] = {}
    for stream in EVENT_STREAMS:
        prefix = event_prefix(stream, day)
        parts = local_parts(source / stream / f"dt={day}")
        removed = delete_prefix(client, prefix)
        for path in parts:
            upload_file(client, path, object_key(prefix, path.name))
        counts[stream] = len(parts)
        print(f"{prefix} parts={len(parts)} deleted={removed}")
    return counts


def generate_day(directory: Path, day: str) -> dict:
    """Write one mega day under ``directory``. No reference tables and no AWS."""
    params = airport_params("mega", SEED)
    index = day_index_for_date(params, day)
    manifest = write_partitioned_airports(
        params,
        directory,
        day_index=index,
        skip_reference=True,
    )
    return manifest


def generate_and_upload(client, day: str) -> dict:
    """Generate one day on local disk, then upload its four prefixes.

    Every S3 call sets ``ExpectedBucketOwner``. There is no separate
    head-bucket, because that API cannot be limited to a prefix.
    """
    with tempfile.TemporaryDirectory(prefix="airport-day-") as temp_name:
        manifest = generate_day(Path(temp_name), day)
        uploaded = upload_day(client, Path(temp_name), day)
    return {
        "date": day,
        "day_index": manifest["day_index"],
        "counts": manifest["counts"],
        "parts": uploaded,
    }


def main(argv: list[str] | None = None) -> int:
    from botocore.exceptions import ClientError

    raw = parse_operating_date(sys.argv[1:] if argv is None else argv)
    try:
        day = resolve_operating_date(raw)
        summary = generate_and_upload(_s3_client(), day)
    except ClientError as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 1
    except (OSError, ValueError, RuntimeError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1
    counts = summary["counts"]
    print(
        f"operating_date={summary['date']} day_index={summary['day_index']} "
        + " ".join(f"{name}={counts.get(name, 0)}" for name in EVENT_STREAMS)
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
