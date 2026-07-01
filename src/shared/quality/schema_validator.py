from dataclasses import dataclass
from enum import Enum

from pyspark.sql import DataFrame
from pyspark.sql import types as T


class FieldIssueKind(Enum):
    MISSING_FIELD = "missing_field"  # expected field not in actual schema
    TYPE_MISMATCH = "type_mismatch"  # field present but different Spark type
    EXTRA_FIELD = "extra_field"  # actual has field not in expected schema


@dataclass(frozen=True)
class FieldIssue:
    field_name: str
    kind: FieldIssueKind
    expected_type: str | None = None  # Spark simpleString (e.g. "bigint")
    actual_type: str | None = None


@dataclass(frozen=True)
class SchemaValidationResult:
    """Outcome of comparing an actual schema against an expected schema.

    is_valid — False when any MISSING_FIELD or TYPE_MISMATCH exists.
                EXTRA_FIELD issues are logged but do not fail validation
                because additive columns are allowed under Delta Lake
                schema evolution (mergeSchema).
    """

    is_valid: bool
    issues: tuple[FieldIssue, ...]

    @property
    def missing_fields(self) -> list[FieldIssue]:
        return [i for i in self.issues if i.kind == FieldIssueKind.MISSING_FIELD]

    @property
    def type_mismatches(self) -> list[FieldIssue]:
        return [i for i in self.issues if i.kind == FieldIssueKind.TYPE_MISMATCH]

    @property
    def extra_fields(self) -> list[FieldIssue]:
        return [i for i in self.issues if i.kind == FieldIssueKind.EXTRA_FIELD]


class SchemaValidator:
    """Compares a Spark schema against an expected contract.

    Designed with a pure-Python core (``validate``) so it can be
    unit-tested without a SparkSession.  The ``validate_df`` method
    is a thin adapter that extracts ``df.schema`` and delegates.

    Validation rules:
    - MISSING_FIELD  → expected column not found in actual schema (blocking)
    - TYPE_MISMATCH  → column present but Spark type differs (blocking)
    - EXTRA_FIELD    → column in actual but not in expected (non-blocking;
                       Delta mergeSchema permits additive evolution)
    """

    def validate(
        self,
        actual: T.StructType,
        expected: T.StructType,
    ) -> SchemaValidationResult:
        actual_map = {f.name: f.dataType.simpleString() for f in actual.fields}
        expected_map = {f.name: f.dataType.simpleString() for f in expected.fields}

        issues: list[FieldIssue] = []

        for name, expected_type in expected_map.items():
            if name not in actual_map:
                issues.append(FieldIssue(name, FieldIssueKind.MISSING_FIELD, expected_type=expected_type))
            elif actual_map[name] != expected_type:
                issues.append(
                    FieldIssue(
                        name,
                        FieldIssueKind.TYPE_MISMATCH,
                        expected_type=expected_type,
                        actual_type=actual_map[name],
                    )
                )

        for name, actual_type in actual_map.items():
            if name not in expected_map:
                issues.append(FieldIssue(name, FieldIssueKind.EXTRA_FIELD, actual_type=actual_type))

        blocking = [i for i in issues if i.kind in (FieldIssueKind.MISSING_FIELD, FieldIssueKind.TYPE_MISMATCH)]
        return SchemaValidationResult(is_valid=not blocking, issues=tuple(issues))

    def validate_df(
        self,
        df: DataFrame,
        expected: T.StructType,
    ) -> SchemaValidationResult:
        return self.validate(df.schema, expected)
