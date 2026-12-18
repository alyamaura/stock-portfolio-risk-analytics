import json
from datetime import datetime
from pathlib import Path

from pyspark.sql import functions as F

from src.silver.silver_transformation import create_spark_session


TABLES = [
    "emiten",
    "investor",
    "indeks_harian",
    "harga_harian",
    "harga_intraday",
    "transaksi",
    "dividen",
]

REJECTED_ROOT = Path("/app/data/silver/_rejected")
CALENDAR_PATH = (
    "/app/config/market_calendar/"
    "market_calendar_idx_2023_2027.csv"
)
OUTPUT_DIR = Path("/app/logs/data-engineering/reports")


def main():
    spark = create_spark_session()
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

    report = {
        "audit_name": "Silver Rejected Records Audit",
        "developer": "data-engineering",
        "executed_at": datetime.now().astimezone().isoformat(),
        "status": "SUCCESS",
        "tables": {},
        "transaction_calendar_audit": {},
        "calendar_sample_check": {},
    }

    try:
        # Audit rejected records per dataset
        for table in TABLES:
            path = str(REJECTED_ROOT / table)

            df = spark.read.parquet(path)
            total = df.count()

            reasons = [
                {
                    "reason": row["_rejection_reason"],
                    "count": row["count"],
                }
                for row in (
                    df.groupBy("_rejection_reason")
                    .count()
                    .orderBy(F.desc("count"))
                    .collect()
                )
            ]

            report["tables"][table] = {
                "rejected_rows": total,
                "reason_breakdown": reasons,
            }

        # Compare rejected transaction dates with BEI calendar
        transactions = (
            spark.read.parquet(str(REJECTED_ROOT / "transaksi"))
            .withColumn("date", F.to_date("waktu_order"))
            .select("date")
            .distinct()
        )

        calendar = (
            spark.read.option("header", True)
            .csv(CALENDAR_PATH)
            .select(
                F.to_date("date", "yyyy-MM-dd").alias("date"),
                F.lower(F.trim("is_trading_day")).alias("is_trading_day"),
                "reason",
            )
        )

        matched = transactions.join(calendar, "date", "left")

        unmatched = matched.filter(
            (F.col("is_trading_day") != "false")
            | F.col("is_trading_day").isNull()
        )

        report["transaction_calendar_audit"] = {
            "unique_rejected_dates": transactions.count(),
            "matched_closed_dates": matched.filter(
                F.col("is_trading_day") == "false"
            ).count(),
            "unmatched_or_trading_dates": unmatched.count(),
            "unmatched_dates": [
                row.asDict()
                for row in unmatched.orderBy("date").collect()
            ],
            "status": (
                "PASS" if unmatched.count() == 0 else "REVIEW_REQUIRED"
            ),
        }

        # Verify the known 5 September 2025 calendar entry
        sample = (
            calendar.filter(F.col("date") == F.lit("2025-09-05"))
            .collect()
        )

        report["calendar_sample_check"] = {
            "date": "2025-09-05",
            "expected_is_trading_day": "false",
            "actual": sample[0].asDict() if sample else None,
            "status": (
                "PASS"
                if sample and sample[0]["is_trading_day"] == "false"
                else "REVIEW_REQUIRED"
            ),
        }

        if (
            report["transaction_calendar_audit"]["status"]
            != "PASS"
            or report["calendar_sample_check"]["status"]
            != "PASS"
        ):
            report["status"] = "REVIEW_REQUIRED"

    except Exception as exc:
        report["status"] = "FAILED"
        report["error"] = str(exc)
        raise

    finally:
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        output_file = OUTPUT_DIR / f"silver_rejected_audit_{timestamp}.json"

        with output_file.open("w", encoding="utf-8") as file:
            json.dump(report, file, indent=4, ensure_ascii=False, default=str)

        print(f"\nAudit status: {report['status']}")
        print(f"Report saved: {output_file}")

        spark.stop()


if __name__ == "__main__":
    main()