"""
Referential Integrity Tests (unit — pure Python core)
======================================================

ReferentialChecker.check() validates that every FK value in a source list
exists in a target set.

Why referential integrity matters in a Lakehouse:
  - Dimension tables are loaded before fact tables, but there is no database-
    level constraint enforcement (unlike RDBMS).
  - An orphan fact row (FK not in any dimension) produces a NULL in GROUP BY
    aggregations, silently excluding revenue from reports.
  - The Kimball "unknown member" pattern (-1 SK) mitigates this at load time,
    but RI checks catch upstream data quality issues before they reach Gold.

NULL FK values are excluded from the check:
  - NULL FK = "customer not captured"; this is a COMPLETENESS issue, not an
    integrity issue.  Mixing the two checks would produce misleading metrics.
  - Completeness is handled by DQChecker with a separate COMPLETENESS rule.
"""

import pytest

from shared.quality.referential_checker import ReferentialChecker


@pytest.mark.unit
def test_all_keys_present_returns_no_orphans():
    """Every source key exists in target set → orphan_count = 0, is_valid = True."""
    source = [1, 2, 3, 4, 5]
    valid = {1, 2, 3, 4, 5}

    result = ReferentialChecker().check(source, valid, "customer_id", "customers")

    assert result.is_valid is True
    assert result.orphan_count == 0
    assert result.total_count == 5
    assert result.orphan_rate == 0.0


@pytest.mark.unit
def test_orphan_keys_detected_correctly():
    """Keys missing from target set are counted and sampled as examples."""
    source = [1, 2, 99, 100]  # 99 and 100 are orphans
    valid = {1, 2, 3}

    result = ReferentialChecker().check(source, valid, "customer_id", "customers")

    assert result.is_valid is False
    assert result.orphan_count == 2
    assert result.total_count == 4
    assert result.orphan_rate == pytest.approx(0.5)


@pytest.mark.unit
def test_orphan_examples_are_sampled():
    """Up to 5 orphan examples are returned (not the full list)."""
    source = list(range(100, 120))  # 20 orphans
    valid: set[int] = set()

    result = ReferentialChecker().check(source, valid, "order_id", "orders")

    assert result.orphan_count == 20
    assert len(result.orphan_examples) <= 5


@pytest.mark.unit
def test_null_fk_values_excluded_from_totals():
    """NULL FK values do not count toward total_count or orphan_count.

    WHY: NULL FKs are handled separately by DQ COMPLETENESS rules.
    Including them here would inflate orphan_rate and create false positives
    in referential integrity reports.
    """
    source = [1, None, 2, None]  # 2 nulls, 2 valid FKs
    valid = {1, 2}

    result = ReferentialChecker().check(source, valid, "customer_id", "customers")

    assert result.total_count == 2  # only non-null values counted
    assert result.orphan_count == 0
    assert result.is_valid is True


@pytest.mark.unit
def test_empty_source_returns_zero_counts():
    """Empty source list → total = 0, orphan = 0, is_valid = True."""
    result = ReferentialChecker().check([], {1, 2, 3}, "product_id", "products")

    assert result.total_count == 0
    assert result.orphan_count == 0
    assert result.orphan_rate == 0.0
    assert result.is_valid is True


@pytest.mark.unit
def test_orphan_examples_are_string_representations():
    """Orphan examples are stored as strings for JSON serialization."""
    source = [42, 99]
    valid = {1}

    result = ReferentialChecker().check(source, valid, "product_id", "products")

    assert all(isinstance(ex, str) for ex in result.orphan_examples)
