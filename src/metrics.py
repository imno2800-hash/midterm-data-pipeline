from __future__ import annotations

import json
import time

from dataclasses import asdict, dataclass, field

from datetime import datetime, timezone

from pathlib import Path

from typing import Any


# ============================================================
# Project Paths
# ============================================================

PROJECT_ROOT = Path(__file__).resolve().parent.parent

RESULTS_FILE = (
    PROJECT_ROOT
    / "reports"
    / "results.json"
)


# ============================================================
# Pipeline Metrics
# ============================================================

@dataclass
class PipelineMetrics:
    """
    Metrics for one pipeline run.

    Official project fields:
        id_run
        file_name
        file_size_mb
        used_engine
        read_rows
        loaded_raw
        count_valid
        count_corrected
        count_quarantine
        seconds_elapsed
        throughput
        batch_size
        partitions
        counts_case_error
        count_inserted
        count_updated
        count_unchanged

    Compatibility fields/methods are also provided for
    the existing project tests and pipeline code.
    """

    # ========================================================
    # Run Information
    # ========================================================

    id_run: str

    file_name: str | None = None

    file_size_mb: float | None = None

    used_engine: str | None = None

    # ========================================================
    # Input / Quality Metrics
    # ========================================================

    read_rows: int = 0

    loaded_raw: int = 0

    count_valid: int = 0

    count_corrected: int = 0

    count_quarantine: int = 0

    # ========================================================
    # Performance Metrics
    # ========================================================

    seconds_elapsed: float = 0.0

    throughput: float = 0.0

    batch_size: int | None = None

    partitions: int | None = None

    # ========================================================
    # Error Statistics
    # ========================================================

    counts_case_error: dict[str, int] = field(
        default_factory=dict
    )

    # ========================================================
    # Incremental Metrics
    # ========================================================

    count_inserted: int = 0

    count_updated: int = 0

    count_unchanged: int = 0

    count_failed: int = 0

    # ========================================================
    # Watermark
    # ========================================================

    watermark_version: int | None = None

    watermark_updated_at: str | None = None

    # ========================================================
    # Run Status
    # ========================================================

    status: str = "RUNNING"

    started_at: str = field(
        default_factory=lambda:
        datetime.now(
            timezone.utc
        ).isoformat()
    )

    completed_at: str | None = None

    # ========================================================
    # Internal Timer
    # ========================================================

    _start_time: float = field(
        default_factory=time.perf_counter,
        repr=False,
        compare=False,
    )

    # ========================================================
    # INSERT
    # ========================================================

    def record_insert(self) -> None:
        """
        Record one successful INSERT.
        """

        self.count_inserted += 1

    # ========================================================
    # UPDATE
    # ========================================================

    def record_update(self) -> None:
        """
        Record one successful UPDATE.
        """

        self.count_updated += 1

    # ========================================================
    # UNCHANGED
    # ========================================================

    def record_unchanged(self) -> None:
        """
        Record one UNCHANGED record.
        """

        self.count_unchanged += 1

    # ========================================================
    # FAILURE
    # ========================================================

    def record_failure(self) -> None:
        """
        Record one processing failure.
        """

        self.count_failed += 1

    # ========================================================
    # VALID
    # ========================================================

    def record_valid(self) -> None:
        """
        Record one valid record.
        """

        self.count_valid += 1

    # ========================================================
    # CORRECTED
    # ========================================================

    def record_corrected(self) -> None:
        """
        Record one corrected record.
        """

        self.count_corrected += 1

    # ========================================================
    # QUARANTINE
    # ========================================================

    def record_quarantine(
        self,
        error_code: str | None = None,
    ) -> None:
        """
        Record one quarantined record.

        Optionally increment the counter for a specific
        error code.
        """

        self.count_quarantine += 1

        if error_code:

            self.counts_case_error[
                error_code
            ] = (
                self.counts_case_error.get(
                    error_code,
                    0,
                )
                + 1
            )

    # ========================================================
    # READ ROW
    # ========================================================

    def record_read_row(self) -> None:
        """
        Record one input row read.
        """

        self.read_rows += 1

    # ========================================================
    # RAW LOADED
    # ========================================================

    def record_raw_loaded(self) -> None:
        """
        Record one record loaded into Raw.
        """

        self.loaded_raw += 1

    # ========================================================
    # WATERMARK
    # ========================================================

    def set_watermark(
        self,
        watermark: tuple[int, datetime] | None,
    ) -> None:
        """
        Store the latest watermark.

        Watermark format:

            (version, updated_at)
        """

        if watermark is None:

            self.watermark_version = None

            self.watermark_updated_at = None

            return

        version, updated_at = watermark

        self.watermark_version = int(
            version
        )

        self.watermark_updated_at = (
            updated_at.isoformat()
        )

    # ========================================================
    # FINISH
    # ========================================================

    def finish(
        self,
        status: str = "SUCCESS",
    ) -> None:
        """
        Finish the pipeline run.

        Calculates elapsed time and throughput.
        """

        self.completed_at = (
            datetime.now(
                timezone.utc
            ).isoformat()
        )

        self.status = status

        self.seconds_elapsed = round(
            time.perf_counter()
            - self._start_time,
            3,
        )

        if self.seconds_elapsed > 0:

            self.throughput = round(
                self.read_rows
                / self.seconds_elapsed,
                2,
            )

        else:

            self.throughput = 0.0

    # ========================================================
    # Compatibility: run_id
    # ========================================================

    @property
    def run_id(self) -> str:
        """
        Backward-compatible alias.

        Old code:
            metrics.run_id

        New official field:
            metrics.id_run
        """

        return self.id_run

    # ========================================================
    # Compatibility: records_processed
    # ========================================================

    @property
    def records_processed(self) -> int:
        """
        Backward-compatible processed count.

        Includes:

            INSERT
            UPDATE
            UNCHANGED
            FAILURE
        """

        return (
            self.count_inserted
            + self.count_updated
            + self.count_unchanged
            + self.count_failed
        )

    # ========================================================
    # Compatibility: records_inserted
    # ========================================================

    @property
    def records_inserted(self) -> int:
        """
        Backward-compatible alias.
        """

        return self.count_inserted

    # ========================================================
    # Compatibility: records_updated
    # ========================================================

    @property
    def records_updated(self) -> int:
        """
        Backward-compatible alias.
        """

        return self.count_updated

    # ========================================================
    # Compatibility: records_unchanged
    # ========================================================

    @property
    def records_unchanged(self) -> int:
        """
        Backward-compatible alias.
        """

        return self.count_unchanged

    # ========================================================
    # Compatibility: records_failed
    # ========================================================

    @property
    def records_failed(self) -> int:
        """
        Backward-compatible alias.
        """

        return self.count_failed

    # ========================================================
    # Convert To Dictionary
    # ========================================================

    def to_dict(self) -> dict[str, Any]:
        """
        Convert metrics into a JSON-compatible dictionary.

        Both:

            id_run

        and the old:

            run_id

        are included for compatibility.
        """

        data = asdict(self)

        # Internal implementation field.
        data.pop(
            "_start_time",
            None,
        )

        # ----------------------------------------------------
        # Backward compatibility
        # ----------------------------------------------------

        data["run_id"] = self.id_run

        data["records_processed"] = (
            self.records_processed
        )

        data["records_inserted"] = (
            self.count_inserted
        )

        data["records_updated"] = (
            self.count_updated
        )

        data["records_unchanged"] = (
            self.count_unchanged
        )

        data["records_failed"] = (
            self.count_failed
        )

        return data


# ============================================================
# Create Metrics
# ============================================================

def create_metrics(
    run_id: str,
    file_name: str | None = None,
    file_size_mb: float | None = None,
    used_engine: str | None = None,
    batch_size: int | None = None,
    partitions: int | None = None,
) -> PipelineMetrics:
    """
    Create a new PipelineMetrics instance.
    """

    if not run_id:

        raise ValueError(
            "run_id must not be empty."
        )

    return PipelineMetrics(
        id_run=run_id,
        file_name=file_name,
        file_size_mb=file_size_mb,
        used_engine=used_engine,
        batch_size=batch_size,
        partitions=partitions,
    )


# ============================================================
# Save Results
# ============================================================

def save_results(
    metrics: PipelineMetrics,
    results_file: Path = RESULTS_FILE,
) -> None:
    """
    Append one pipeline run to reports/results.json.

    Existing runs are preserved.
    """

    results_file.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    new_result = metrics.to_dict()

    # --------------------------------------------------------
    # Read existing results
    # --------------------------------------------------------

    if results_file.exists():

        try:

            content = (
                results_file.read_text(
                    encoding="utf-8"
                )
            )

            data = json.loads(
                content
            )

            if not isinstance(
                data,
                list,
            ):

                data = []

        except (
            json.JSONDecodeError,
            OSError,
        ):

            data = []

    else:

        data = []

    # --------------------------------------------------------
    # Append new result
    # --------------------------------------------------------

    data.append(
        new_result
    )

    # --------------------------------------------------------
    # Save
    # --------------------------------------------------------

    results_file.write_text(
        json.dumps(
            data,
            ensure_ascii=False,
            indent=2,
        ),
        encoding="utf-8",
    )