"""
ReferentialChecker Integration Tests (Spark-based)
====================================================

Tests ReferentialChecker.check_df() which uses LEFT ANTI JOIN to find
FK values in a source DataFrame that have no matching row in target.

All DataFrames created via spark.sql() to work on Windows without winutils.

Why LEFT ANTI JOIN:
- Returns only non-matching source rows without inflating cardinality.
- More efficient than LEFT JOIN + filter for large datasets (early exit on match).
- Correct for FK validation: "give me rows from source with NO match in target."
"""

import pytest

from shared.quality.referential_checker import ReferentialChecker


@pytest.mark.integration
def test_all_fks_resolved_returns_no_orphans(spark, source_with_orphan_fks_df, customers_df):
    """When customer_id 10 and 11 exist in target, only 99 and 100 are orphans."""
    source = spark.sql("""
        SELECT 1L AS order_id, 10L AS customer_id
        UNION ALL
        SELECT 2L, 11L
    """)

    result = ReferentialChecker().check_df(source, customers_df, "customer_id", "id", "customers")

    assert result.is_valid is True
    assert result.orphan_count == 0
    assert result.total_count == 2


@pytest.mark.integration
def test_orphan_fks_detected_with_correct_count(spark, source_with_orphan_fks_df, customers_df):
    """customer_id 99 and 100 are not in target → 2 orphans detected."""
    result = ReferentialChecker().check_df(source_with_orphan_fks_df, customers_df, "customer_id", "id", "customers")

    assert result.is_valid is False
    assert result.orphan_count == 2
    assert result.total_count == 3
    assert result.orphan_rate == pytest.approx(2 / 3, rel=1e-3)


@pytest.mark.integration
def test_null_fks_excluded_from_totals(spark, source_with_null_fks_df, customers_df):
    """NULL FK values are excluded — COMPLETENESS issue, not referential integrity."""
    result = ReferentialChecker().check_df(source_with_null_fks_df, customers_df, "customer_id", "id", "customers")

    assert result.total_count == 1  # only non-null counted
    assert result.orphan_count == 0
    assert result.is_valid is True


@pytest.mark.integration
def test_empty_source_returns_zero_orphans(spark, empty_source_df, customers_df):
    """Empty source → total=0, orphan=0, is_valid=True."""
    result = ReferentialChecker().check_df(empty_source_df, customers_df, "customer_id", "id", "customers")

    assert result.total_count == 0
    assert result.orphan_count == 0
    assert result.is_valid is True


@pytest.mark.integration
def test_all_fks_orphaned_when_target_empty(spark, source_with_orphan_fks_df, empty_target_df):
    """When target is empty, every FK is an orphan → 100% orphan rate."""
    result = ReferentialChecker().check_df(source_with_orphan_fks_df, empty_target_df, "customer_id", "id", "customers")

    assert result.orphan_count == 3
    assert result.orphan_rate == pytest.approx(1.0)
    assert result.is_valid is False
