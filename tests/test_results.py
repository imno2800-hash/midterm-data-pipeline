import json

from src.metrics import (
    create_metrics,
    save_results,
)


def test_save_results_creates_json_file(
    tmp_path,
):
    results_file = (
        tmp_path / "results.json"
    )

    metrics = create_metrics(
        "run-results-001",
        file_name="delta.csv",
        file_size_mb=1.5,
        used_engine="INCREMENTAL",
        batch_size=100,
    )

    metrics.record_insert()
    metrics.record_update()
    metrics.record_unchanged()

    metrics.finish(
        status="SUCCESS"
    )

    save_results(
        metrics,
        results_file,
    )

    assert results_file.exists()

    data = json.loads(
        results_file.read_text(
            encoding="utf-8"
        )
    )

    assert isinstance(
        data,
        list,
    )

    assert len(data) == 1

    result = data[0]

    assert (
        result["id_run"]
        == "run-results-001"
    )

    assert (
        result["file_name"]
        == "delta.csv"
    )

    assert (
        result["file_size_mb"]
        == 1.5
    )

    assert (
        result["used_engine"]
        == "INCREMENTAL"
    )

    assert (
        result["count_inserted"]
        == 1
    )

    assert (
        result["count_updated"]
        == 1
    )

    assert (
        result["count_unchanged"]
        == 1
    )

    assert (
        result["status"]
        == "SUCCESS"
    )

    assert (
        "seconds_elapsed"
        in result
    )

    assert (
        "throughput"
        in result
    )


def test_save_results_preserves_previous_runs(
    tmp_path,
):
    results_file = (
        tmp_path / "results.json"
    )

    first = create_metrics(
        "run-001"
    )

    first.finish()

    save_results(
        first,
        results_file,
    )

    second = create_metrics(
        "run-002"
    )

    second.finish()

    save_results(
        second,
        results_file,
    )

    data = json.loads(
        results_file.read_text(
            encoding="utf-8"
        )
    )

    assert len(data) == 2

    assert data[0]["id_run"] == "run-001"
    assert data[1]["id_run"] == "run-002"