import argparse
import csv
from pathlib import Path


def create_sample(input_file: Path, output_file: Path, rows: int) -> int:
    """
    Create a reproducible small CSV sample using streaming.
    The full input file is never loaded into memory.
    """

    if rows <= 0:
        raise ValueError("rows must be greater than zero.")

    if not input_file.exists():
        raise FileNotFoundError(
            f"Input file does not exist: {input_file}"
        )

    output_file.parent.mkdir(
        parents=True,
        exist_ok=True
    )

    written_rows = 0

    with (
        input_file.open(
            mode="r",
            encoding="utf-8-sig",
            newline=""
        ) as source,
        output_file.open(
            mode="w",
            encoding="utf-8",
            newline=""
        ) as destination
    ):
        reader = csv.reader(source)
        writer = csv.writer(destination)

        # Write CSV header
        header = next(reader)
        writer.writerow(header)

        # Stream only the requested number of records
        for row in reader:
            writer.writerow(row)
            written_rows += 1

            if written_rows >= rows:
                break

    return written_rows


def parse_arguments() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Create a small CSV sample from a large CSV file."
    )

    parser.add_argument(
        "--input",
        required=True,
        help="Path to the original large CSV file."
    )

    parser.add_argument(
        "--output",
        default="data/samples/orders_sample.csv",
        help="Path for the generated sample CSV."
    )

    parser.add_argument(
        "--rows",
        type=int,
        default=100000,
        help="Number of data records to copy."
    )

    return parser.parse_args()


def main() -> None:
    args = parse_arguments()

    input_file = Path(args.input)
    output_file = Path(args.output)

    print("=" * 60)
    print("SMALL SAMPLE CREATION")
    print("=" * 60)

    print(f"Input : {input_file}")
    print(f"Output: {output_file}")
    print(f"Rows  : {args.rows}")
    print()

    written_rows = create_sample(
        input_file=input_file,
        output_file=output_file,
        rows=args.rows
    )

    print("Sample created successfully.")
    print(f"Records written: {written_rows}")
    print(f"Output file    : {output_file}")
    print("=" * 60)


if __name__ == "__main__":
    main()