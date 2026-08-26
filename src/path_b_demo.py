from __future__ import annotations

from datetime import datetime

from config.settings import MONGODB_VALIDATED_COLLECTION

from src.elt_pipeline import run_elt_pipeline
from src.mongo_setup import (
    get_database,
    get_mongo_client,
)


# ============================================================
# Demo Database
# ============================================================

DEMO_DATABASE = "midterm_data_pipeline_path_b_demo"


# ============================================================
# Record Helper
# ============================================================

def make_record(
    order_id: str,
    version: int,
    updated_at: str,
    status: str,
) -> dict:
    return {
        "order_id": order_id,
        "version": version,
        "updated_at": updated_at,
        "status": status,
    }


# ============================================================
# Database Cleanup
# ============================================================

def prepare_database():
    """
    Create a clean database for the Path B demonstration.
    """

    client = get_mongo_client()

    client.admin.command("ping")

    database = client[
        DEMO_DATABASE
    ]

    database[
        MONGODB_VALIDATED_COLLECTION
    ].drop()

    database[
        "pipeline_metadata"
    ].drop()

    database[
        MONGODB_VALIDATED_COLLECTION
    ].create_index(
        [("order_id", 1)],
        unique=True,
        name="unique_order_id",
    )

    return client, database


# ============================================================
# Print Result
# ============================================================

def print_result(
    title: str,
    result: dict,
) -> None:

    print()
    print("=" * 70)
    print(title)
    print("=" * 70)

    print(
        f"id_run          : "
        f"{result.get('id_run')}"
    )

    print(
        f"status          : "
        f"{result.get('status')}"
    )

    print(
        f"inserted        : "
        f"{result.get('count_inserted')}"
    )

    print(
        f"updated         : "
        f"{result.get('count_updated')}"
    )

    print(
        f"unchanged       : "
        f"{result.get('count_unchanged')}"
    )

    print(
        f"watermark       : "
        f"{result.get('watermark_version')}"
    )

    print(
        f"elapsed seconds : "
        f"{result.get('seconds_elapsed')}"
    )


# ============================================================
# Main Demo
# ============================================================

def main() -> None:

    client, database = prepare_database()

    try:

        # ====================================================
        # TEST 1
        # Initial Load
        # ====================================================

        initial_records = [

            make_record(
                "طلب-demo-001",
                1,
                "2025-01-01T10:00:00",
                "confirmed",
            ),

            make_record(
                "طلب-demo-002",
                1,
                "2025-01-01T11:00:00",
                "confirmed",
            ),

        ]

        initial_result = run_elt_pipeline(
            initial_records,
            "path-b-initial",
            database=database,
        )

        print_result(
            "PATH B - TEST 1: INITIAL LOAD",
            initial_result,
        )

        # ====================================================
        # TEST 2
        # Delta: UPDATE + INSERT
        # ====================================================

        delta_records = [

            # Existing order -> UPDATE
            make_record(
                "طلب-demo-001",
                2,
                "2025-01-02T10:00:00",
                "shipped",
            ),

            # New order -> INSERT
            #
            # version=2 is intentionally used so it is newer
            # than the Initial Load watermark.
            make_record(
                "طلب-demo-003",
                2,
                "2025-01-02T11:00:00",
                "confirmed",
            ),

        ]

        delta_result = run_elt_pipeline(
            delta_records,
            "path-b-delta-001",
            database=database,
        )

        print_result(
            "PATH B - TEST 2: DELTA UPDATE + INSERT",
            delta_result,
        )

        # ====================================================
        # TEST 3
        # Re-run same Delta
        # ====================================================

        #
        # Important:
        #
        # We use the same records again.
        #
        # The current Student 2 watermark filter will normally
        # reject already-consumed records before classification.
        #
        # Therefore this run demonstrates watermark-level
        # idempotency:
        #
        # no INSERT
        # no UPDATE
        # no duplicate
        #

        replay_result = run_elt_pipeline(
            delta_records,
            "path-b-delta-replay",
            database=database,
        )

        print_result(
            "PATH B - TEST 3: REPLAY SAME DELTA",
            replay_result,
        )

        # ====================================================
        # Final MongoDB State
        # ====================================================

        collection = database[
            MONGODB_VALIDATED_COLLECTION
        ]

        final_count = collection.count_documents(
            {}
        )

        print()
        print("=" * 70)
        print("FINAL PATH B STATE")
        print("=" * 70)

        print(
            f"validated records : "
            f"{final_count}"
        )

        print()

        for document in collection.find(
            {},
            {
                "_id": 0
            },
        ).sort(
            "order_id",
            1,
        ):

            print(document)

        # ====================================================
        # Assertions
        # ====================================================

        assert (
            initial_result[
                "count_inserted"
            ]
            == 2
        )

        assert (
            delta_result[
                "count_inserted"
            ]
            == 1
        )

        assert (
            delta_result[
                "count_updated"
            ]
            == 1
        )

        assert (
            replay_result[
                "count_inserted"
            ]
            == 0
        )

        assert (
            replay_result[
                "count_updated"
            ]
            == 0
        )

        assert final_count == 3

        updated_order = collection.find_one(
            {
                "order_id":
                "طلب-demo-001"
            }
        )

        assert updated_order is not None

        assert (
            updated_order[
                "version"
            ]
            == 2
        )

        assert (
            updated_order[
                "status"
            ]
            == "shipped"
        )

        print()
        print("=" * 70)
        print("PATH B DEMO PASSED")
        print("=" * 70)

    finally:

        client.close()


if __name__ == "__main__":
    main()