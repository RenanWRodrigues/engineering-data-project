from pyspark.sql import SparkSession
import pytest

from gold.dimensions.dim_date import DimDateTransformer


@pytest.mark.integration
class TestDimDateTransformer:
    def test_date_range_covers_full_decade(self, spark: SparkSession) -> None:
        result = DimDateTransformer(spark).transform()
        years = {row.year for row in result.select("year").distinct().collect()}
        assert 2020 in years
        assert 2030 in years

    def test_date_sk_is_yyyymmdd_integer(self, spark: SparkSession) -> None:
        result = DimDateTransformer(spark).transform()
        row = result.filter(result["date"] == "2026-06-28").first()
        assert row is not None
        assert row["date_sk"] == 20260628

    def test_weekend_flag_sunday(self, spark: SparkSession) -> None:
        result = DimDateTransformer(spark).transform()
        # 2026-06-28 is a Sunday
        row = result.filter(result["date"] == "2026-06-28").first()
        assert row is not None
        assert row["is_weekend"] is True

    def test_weekend_flag_monday(self, spark: SparkSession) -> None:
        result = DimDateTransformer(spark).transform()
        # 2026-06-29 is a Monday
        row = result.filter(result["date"] == "2026-06-29").first()
        assert row is not None
        assert row["is_weekend"] is False

    def test_leap_year_flag_is_true_for_2024(self, spark: SparkSession) -> None:
        result = DimDateTransformer(spark).transform()
        row = result.filter(result["date"] == "2024-02-29").first()
        assert row is not None
        assert row["is_leap_year"] is True

    def test_leap_year_flag_is_false_for_2025(self, spark: SparkSession) -> None:
        result = DimDateTransformer(spark).transform()
        row = result.filter(result["date"] == "2025-01-01").first()
        assert row is not None
        assert row["is_leap_year"] is False

    def test_month_name_short_is_three_letters(self, spark: SparkSession) -> None:
        result = DimDateTransformer(spark).transform()
        row = result.filter(result["date"] == "2026-01-01").first()
        assert row is not None
        assert row["month_name_short"] == "Jan"

    def test_schema_contains_all_expected_columns(self, spark: SparkSession) -> None:
        result = DimDateTransformer(spark).transform()
        expected = {
            "date_sk",
            "date",
            "year",
            "quarter",
            "month",
            "month_name",
            "month_name_short",
            "week_of_year",
            "day_of_month",
            "day_of_week",
            "day_of_week_name",
            "is_weekend",
            "is_leap_year",
            "_gold_created_at",
        }
        assert expected.issubset(set(result.columns))

    def test_no_duplicate_date_keys(self, spark: SparkSession) -> None:
        result = DimDateTransformer(spark).transform()
        total = result.count()
        unique = result.select("date_sk").distinct().count()
        assert total == unique

    def test_date_sk_is_deterministic_across_runs(self, spark: SparkSession) -> None:
        result_a = DimDateTransformer(spark).transform()
        result_b = DimDateTransformer(spark).transform()
        sk_a = result_a.filter(result_a["date"] == "2025-12-31").first()
        sk_b = result_b.filter(result_b["date"] == "2025-12-31").first()
        assert sk_a is not None
        assert sk_b is not None
        assert sk_a["date_sk"] == sk_b["date_sk"]
