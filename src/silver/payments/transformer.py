from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from shared.quality.rules import DQDimension, DQRule, DQSeverity
from silver.base import SilverTransformer

_VALID_STATUSES = ("COMPLETED", "PENDING", "FAILED", "REFUNDED")


class SilverPaymentsTransformer(SilverTransformer):
    """Cleans and validates Bronze payment records for the Silver layer.

    - Validates amount_charged > 0
    - Validates discount_amount >= 0
    - Validates amount_charged <= original_amount (consistency)
    """

    @property
    def domain(self) -> str:
        return "payments"

    @property
    def natural_key(self) -> str:
        return "payment_id"

    @property
    def merge_key(self) -> str:
        return "payment_id"

    @property
    def partition_columns(self) -> list[str]:
        return ["_silver_date"]

    @property
    def dq_rules(self) -> list[DQRule]:
        valid_statuses = ", ".join(f"'{s}'" for s in _VALID_STATUSES)
        return [
            DQRule(
                name="payment_id_not_null",
                description="Payment ID must not be null",
                dimension=DQDimension.COMPLETENESS,
                severity=DQSeverity.CRITICAL,
                column_expression="payment_id IS NOT NULL",
                error_message="Payment ID is null",
            ),
            DQRule(
                name="amount_charged_positive",
                description="Amount charged must be positive",
                dimension=DQDimension.VALIDITY,
                severity=DQSeverity.CRITICAL,
                column_expression="amount_charged > 0",
                error_message="Amount charged is not positive",
            ),
            DQRule(
                name="discount_not_negative",
                description="Discount amount must not be negative",
                dimension=DQDimension.VALIDITY,
                severity=DQSeverity.WARNING,
                column_expression="discount_amount >= 0",
                error_message="Discount amount is negative",
            ),
            DQRule(
                name="charged_does_not_exceed_original",
                description="Amount charged must not exceed original amount",
                dimension=DQDimension.CONSISTENCY,
                severity=DQSeverity.WARNING,
                column_expression="amount_charged <= original_amount",
                error_message="Amount charged exceeds original amount",
            ),
            DQRule(
                name="payment_status_valid",
                description=f"Payment status must be one of: {', '.join(_VALID_STATUSES)}",
                dimension=DQDimension.VALIDITY,
                severity=DQSeverity.WARNING,
                column_expression=f"payment_status IN ({valid_statuses})",
                error_message="Invalid payment status value",
            ),
        ]

    def _clean_and_standardize(self, df: DataFrame) -> DataFrame:
        return df.select(
            F.col("payment_id"),
            F.col("order_id"),
            F.col("customer_id"),
            F.col("amount_charged"),
            F.col("original_amount"),
            F.col("discount_amount"),
            F.upper(F.trim(F.col("payment_status"))).alias("payment_status"),
            F.upper(F.trim(F.col("payment_method"))).alias("payment_method"),
            F.col("_row_hash"),
            F.col("_bronze_ingested_at"),
            F.col("_batch_id"),
            F.col("_source"),
        )
