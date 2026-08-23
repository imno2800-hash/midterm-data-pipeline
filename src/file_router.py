from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

from config.settings import SMALL_FILE_THRESHOLD_MB


@dataclass(frozen=True)
class FileRoute:
    file_path: Path
    file_size_bytes: int
    file_size_mb: float
    threshold_mb: int
    engine: str
    reason: str
    id_run: str


def get_file_size_bytes(file_path: Path) -> int:
    """
    Return the file size in bytes.
    """
    if not file_path.exists():
        raise FileNotFoundError(
            f"Input file does not exist: {file_path}"
        )

    if not file_path.is_file():
        raise ValueError(
            f"Input path is not a file: {file_path}"
        )

    return file_path.stat().st_size


def create_run_id() -> str:
    """
    Create a unique identifier for the current pipeline run.
    """
    timestamp = datetime.now(timezone.utc).strftime(
        "%Y%m%dT%H%M%SZ"
    )

    unique_part = uuid4().hex[:8]

    return f"run_{timestamp}_{unique_part}"


def route_file(
    file_path: Path,
    threshold_mb: int = SMALL_FILE_THRESHOLD_MB,
) -> FileRoute:
    """
    Detect file size and select the appropriate processing engine.

    Small file:
        size <= threshold -> PYTHON_BATCH

    Large file:
        size > threshold -> PYSPARK
    """

    if threshold_mb <= 0:
        raise ValueError(
            "threshold_mb must be greater than zero."
        )

    file_size_bytes = get_file_size_bytes(file_path)

    file_size_mb = file_size_bytes / (1024 * 1024)

    if file_size_mb <= threshold_mb:
        engine = "PYTHON_BATCH"
        reason = (
            f"File size {file_size_mb:.2f} MB is "
            f"less than or equal to the threshold "
            f"of {threshold_mb} MB."
        )
    else:
        engine = "PYSPARK"
        reason = (
            f"File size {file_size_mb:.2f} MB is "
            f"greater than the threshold "
            f"of {threshold_mb} MB."
        )

    return FileRoute(
        file_path=file_path,
        file_size_bytes=file_size_bytes,
        file_size_mb=file_size_mb,
        threshold_mb=threshold_mb,
        engine=engine,
        reason=reason,
        id_run=create_run_id(),
    )


def print_route(route: FileRoute) -> None:
    """
    Display the routing decision clearly.
    """

    print("=" * 70)
    print("FILE DISCOVERY & ROUTER")
    print("=" * 70)

    print(f"File       : {route.file_path}")
    print(f"Size       : {route.file_size_mb:.2f} MB")
    print(f"Threshold  : {route.threshold_mb} MB")
    print(f"Engine     : {route.engine}")
    print(f"Reason     : {route.reason}")
    print(f"id_run     : {route.id_run}")

    print("=" * 70)