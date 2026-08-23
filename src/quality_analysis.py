"""
Data Quality Analysis for orders_sample.csv.

Run from project root:
    python src/quality_analysis.py

The script:
1. Reads the sample CSV.
2. Applies quality_rules.py.
3. Calculates record-level metrics.
4. Calculates rule-level counts and percentages.
5. Writes reports/results.md.
"""

import csv
from collections import Counter
from pathlib import Path

from quality_rules import validate_records


PROJECT_ROOT = Path(__file__).resolve().parents[1]
INPUT_FILE = PROJECT_ROOT / "data" / "samples" / "orders_sample.csv"
REPORT_FILE = PROJECT_ROOT / "reports" / "results.md"


def analyze(records: list[dict]) -> tuple[list[dict], Counter]:
    """Validate records and calculate rule-level violations."""
    results = validate_records(records)

    rule_counts = Counter()

    for result in results:
        for error in result["quality_errors"]:
            rule_counts[error] += 1

    return results, rule_counts


def build_report(
    total_records: int,
    pass_count: int,
    fail_count: int,
    quality_rate: float,
    total_violations: int,
    rule_counts: Counter,
) -> str:
    """Build the Markdown quality report."""
    lines = [
        "# Data Quality Analysis",
        "",
        "## Dataset",
        "",
        "| Metric | Value |",
        "|---|---:|",
        f"| Total Records | {total_records:,} |",
        f"| PASS Records | {pass_count:,} |",
        f"| FAIL Records | {fail_count:,} |",
        f"| Quality Rate | {quality_rate:.2f}% |",
        f"| Total Quality Violations | {total_violations:,} |",
        "",
        "## Quality Rule Violations",
        "",
        "| Rule | Violations | Failure Rate |",
        "|---|---:|---:|",
    ]

    for rule, count in sorted(
        rule_counts.items(),
        key=lambda item: (-item[1], item[0]),
    ):
        rate = (count / total_records * 100) if total_records else 0
        lines.append(
            f"| `{rule}` | {count:,} | {rate:.2f}% |"
        )

    lines.extend(
        [
            "",
            "## Interpretation",
            "",
            (
                f"- {pass_count:,} records passed all active quality rules."
            ),
            (
                f"- {fail_count:,} records failed at least one quality rule."
            ),
            (
                f"- Overall quality rate: **{quality_rate:.2f}%**."
            ),
            (
                f"- The dataset contains {total_violations:,} rule violations "
                "across the analyzed records."
            ),
            "",
            "## Notes",
            "",
            "- A record can have more than one quality violation.",
            "- Therefore, total violations can be greater than FAIL records.",
            "- Raw data is not modified by this analysis.",
            "- The quality rules are applied before downstream ELT/incremental processing.",
            "",
        ]
    )

    return "\n".join(lines)


def main() -> None:
    print("=" * 60)
    print("DATA QUALITY ANALYSIS")
    print("=" * 60)

    if not INPUT_FILE.exists():
        raise FileNotFoundError(
            f"Input file not found: {INPUT_FILE}"
        )

    with INPUT_FILE.open(
        "r",
        encoding="utf-8-sig",
        newline="",
    ) as file:
        records = list(csv.DictReader(file))

    results, rule_counts = analyze(records)

    total_records = len(records)

    pass_count = sum(
        result["quality_status"] == "PASS"
        for result in results
    )

    fail_count = sum(
        result["quality_status"] == "FAIL"
        for result in results
    )

    quality_rate = (
        pass_count / total_records * 100
        if total_records
        else 0
    )

    total_violations = sum(rule_counts.values())

    print(f"Total records: {total_records}")
    print(f"PASS records: {pass_count}")
    print(f"FAIL records: {fail_count}")
    print(f"Quality rate: {quality_rate:.2f}%")

    print()
    print("=" * 60)
    print("QUALITY RULE VIOLATIONS")
    print("=" * 60)

    for rule, count in sorted(
        rule_counts.items(),
        key=lambda item: (-item[1], item[0]),
    ):
        rate = (
            count / total_records * 100
            if total_records
            else 0
        )
        print(f"{rule}: {count} ({rate:.2f}%)")

    print()
    print("=" * 60)
    print(f"Total quality violations: {total_violations}")
    print("=" * 60)

    report = build_report(
        total_records=total_records,
        pass_count=pass_count,
        fail_count=fail_count,
        quality_rate=quality_rate,
        total_violations=total_violations,
        rule_counts=rule_counts,
    )

    REPORT_FILE.parent.mkdir(parents=True, exist_ok=True)
    REPORT_FILE.write_text(report, encoding="utf-8")

    print()
    print(f"Report written to: {REPORT_FILE}")


if __name__ == "__main__":
    main()