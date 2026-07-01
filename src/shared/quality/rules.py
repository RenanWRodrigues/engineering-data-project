from dataclasses import dataclass
from enum import Enum


class DQSeverity(Enum):
    CRITICAL = "CRITICAL"  # blocks layer promotion when threshold exceeded
    WARNING = "WARNING"  # flags record but allows through
    INFO = "INFO"  # informational only


class DQDimension(Enum):
    COMPLETENESS = "completeness"  # required fields present
    UNIQUENESS = "uniqueness"  # no duplicate business keys
    VALIDITY = "validity"  # format / range / domain checks
    CONSISTENCY = "consistency"  # cross-field business rules
    TIMELINESS = "timeliness"  # date / freshness checks


@dataclass(frozen=True)
class DQRule:
    """A single Data Quality assertion.

    ``column_expression`` is a Spark SQL expression that returns ``True`` when
    the record is **valid**. ``NULL`` results are treated as failures.
    """

    name: str
    description: str
    dimension: DQDimension
    severity: DQSeverity
    column_expression: str
    error_message: str


@dataclass(frozen=True)
class DQResult:
    """Metrics for one DQRule after applying it to a DataFrame."""

    rule_name: str
    dimension: DQDimension
    severity: DQSeverity
    total_count: int
    passed_count: int
    failed_count: int

    @property
    def fail_rate(self) -> float:
        return self.failed_count / self.total_count if self.total_count > 0 else 0.0

    @property
    def pass_rate(self) -> float:
        return 1.0 - self.fail_rate
