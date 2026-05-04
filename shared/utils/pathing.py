from datetime import datetime, timezone
from pathlib import Path


def build_bronze_object_name(file_path: Path, bronze_prefix: str) -> str:
    """Builds a partition-like bronze object path from a local file name."""

    timestamp = datetime.now(tz=timezone.utc)
    return (
        f"{bronze_prefix}/year={timestamp:%Y}/month={timestamp:%m}/"
        f"day={timestamp:%d}/{file_path.name}"
    )
