
import json
from datetime import datetime
from pathlib import Path

from src.silver.silver_transformation import (
    create_spark_session,
    load_holiday_dates,
    add_holiday_flag,
)


def main():
    spark = None

    report = {
        "test_name": "BEI Market Calendar Integration Test",
        "executed_at": datetime.now().astimezone().isoformat(),
        "status": "FAILED",
        "tests": [],
    }

    output_dir = Path("logs/data-engineering/reports")
    output_dir.mkdir(parents=True, exist_ok=True)

    output_file = output_dir / (
        f"market_calendar_test_{datetime.now().strftime('%Y%m%d_%H%M%S')}.json"
    )

    try:
        spark = create_spark_session()
        holidays = load_holiday_dates(spark)

        test_data = [
            ("2024-01-01", True, "National holiday"),
            ("2024-01-02", False, "Normal trading day"),
            ("2024-01-06", True, "Saturday"),
            ("2024-02-14", True, "Election holiday"),
        ]

        df = spark.createDataFrame(
            [(date,) for date, _, _ in test_data],
            ["date"],
        )

        results = (
            add_holiday_flag(df, "date", holidays)
            .select("date", "_market_closed")
            .collect()
        )

        actual_results = {
            row["date"]: bool(row["_market_closed"])
            for row in results
        }

        for date, expected, description in test_data:
            actual = actual_results.get(date)
            passed = actual == expected

            report["tests"].append({
                "date": date,
                "description": description,
                "expected": expected,
                "actual": actual,
                "status": "PASS" if passed else "FAIL",
            })

        report["status"] = (
            "PASSED"
            if all(test["status"] == "PASS" for test in report["tests"])
            else "FAILED"
        )

    except Exception as exc:
        report["error"] = str(exc)
        report["status"] = "FAILED"

    finally:
        if spark is not None:
            spark.stop()

        with output_file.open("w", encoding="utf-8") as file:
            json.dump(report, file, indent=4, ensure_ascii=False)

        print("\n========== MARKET CALENDAR TEST ==========")
        print(f"Status : {report['status']}")
        print(f"Report : {output_file}")

        for test in report["tests"]:
            print(
                f"{test['date']} | "
                f"Expected: {test['expected']} | "
                f"Actual: {test['actual']} | "
                f"{test['status']}"
            )

        if report["status"] != "PASSED":
            raise SystemExit(1)


if __name__ == "__main__":
    main()
