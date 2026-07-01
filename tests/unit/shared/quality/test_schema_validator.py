"""
Schema Validation Tests
=======================

SchemaValidator compares an actual PySpark StructType against an expected
contract without requiring a SparkSession.  It detects three classes of issue:

- MISSING_FIELD   — a required column is absent → is_valid = False
- TYPE_MISMATCH   — column exists but has the wrong type (e.g. STRING vs BIGINT)
                  → is_valid = False; silent type promotion can corrupt downstream
                    calculations (e.g. BIGINT revenue sum on a STRING column).
- EXTRA_FIELD     — column not in expected schema; allowed under Delta
                  mergeSchema (additive evolution) → is_valid = True.

Nullability differences are NOT validated here because:
  (a) Spark enforces nullability loosely in practice (does not reject nulls
      unless the writer explicitly checks);
  (b) null-content issues are handled by DQChecker COMPLETENESS rules.
"""

import pytest

from shared.quality.schema_validator import FieldIssueKind, SchemaValidator


@pytest.mark.unit
def test_validate_matching_schema_returns_valid(expected_schema, matching_schema):
    """No issues when actual schema perfectly matches expected schema."""
    result = SchemaValidator().validate(matching_schema, expected_schema)

    assert result.is_valid is True
    assert result.issues == ()


@pytest.mark.unit
def test_validate_missing_field_makes_result_invalid(expected_schema, schema_with_missing_field):
    """A required column absent from actual schema → is_valid = False.

    WHY: downstream transformations reference columns by name.  Missing columns
    produce runtime AnalysisExceptions that crash the entire Spark job rather
    than flagging individual records.  Catching this before execution is critical.
    """
    result = SchemaValidator().validate(schema_with_missing_field, expected_schema)

    assert result.is_valid is False
    missing_names = {i.field_name for i in result.missing_fields}
    assert "customer_id" in missing_names
    assert "total_amount" in missing_names


@pytest.mark.unit
def test_validate_missing_field_records_correct_expected_type(expected_schema, schema_with_missing_field):
    """Missing field issue includes the expected type for actionable diagnostics."""
    result = SchemaValidator().validate(schema_with_missing_field, expected_schema)

    customer_issue = next(i for i in result.missing_fields if i.field_name == "customer_id")
    assert customer_issue.expected_type == "bigint"
    assert customer_issue.actual_type is None
    assert customer_issue.kind == FieldIssueKind.MISSING_FIELD


@pytest.mark.unit
def test_validate_type_mismatch_makes_result_invalid(expected_schema, schema_with_type_mismatch):
    """A column with the wrong Spark type → is_valid = False.

    WHY: StringType where LongType is expected means aggregations like SUM and
    AVG silently return null instead of raising an error.  This corrupts revenue
    metrics without any visible warning at query time.
    """
    result = SchemaValidator().validate(schema_with_type_mismatch, expected_schema)

    assert result.is_valid is False
    mismatch_names = {i.field_name for i in result.type_mismatches}
    assert "order_id" in mismatch_names


@pytest.mark.unit
def test_validate_type_mismatch_records_both_types(expected_schema, schema_with_type_mismatch):
    """Type mismatch issue includes both expected and actual types for diagnosis."""
    result = SchemaValidator().validate(schema_with_type_mismatch, expected_schema)

    issue = next(i for i in result.type_mismatches if i.field_name == "order_id")
    assert issue.expected_type == "bigint"
    assert issue.actual_type == "string"
    assert issue.kind == FieldIssueKind.TYPE_MISMATCH


@pytest.mark.unit
def test_validate_extra_field_does_not_fail_validation(expected_schema, schema_with_extra_field):
    """An extra column in actual schema is non-blocking — only an informational note.

    WHY: Delta Lake schema evolution (mergeSchema) allows pipeline jobs to add
    new columns to existing tables.  Rejecting extra columns would block
    legitimate forward-compatible schema upgrades.
    """
    result = SchemaValidator().validate(schema_with_extra_field, expected_schema)

    assert result.is_valid is True
    extra_names = {i.field_name for i in result.extra_fields}
    assert "_batch_id" in extra_names
    assert all(i.kind == FieldIssueKind.EXTRA_FIELD for i in result.extra_fields)


@pytest.mark.unit
def test_validate_empty_expected_schema_always_valid():
    """An empty expected schema has no requirements → always valid, all fields extra."""
    from pyspark.sql import types as T

    actual = T.StructType([T.StructField("id", T.LongType())])
    expected = T.StructType([])

    result = SchemaValidator().validate(actual, expected)

    assert result.is_valid is True
    assert len(result.extra_fields) == 1


@pytest.mark.unit
def test_validate_decimal_type_precision_triggers_mismatch():
    """DecimalType(10,2) and DecimalType(18,2) are different Spark types → TYPE_MISMATCH.

    WHY: smaller precision may overflow on large monetary values, silently
    truncating results.  The expected contract's precision must be enforced.
    """
    from pyspark.sql import types as T

    actual = T.StructType([T.StructField("price", T.DecimalType(10, 2))])
    expected = T.StructType([T.StructField("price", T.DecimalType(18, 2))])

    result = SchemaValidator().validate(actual, expected)

    assert result.is_valid is False
    assert result.type_mismatches[0].field_name == "price"
    assert "10,2" in result.type_mismatches[0].actual_type
    assert "18,2" in result.type_mismatches[0].expected_type
