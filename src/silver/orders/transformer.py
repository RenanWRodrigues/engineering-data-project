from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from shared.quality.rules import DQDimension, DQRule, DQSeverity
from silver.base import SilverTransformer


class SilverOrdersTransformer(SilverTransformer):
    """Cleans and validates Bronze order records for the Silver layer.

    - Derives discount_amount from (total - discounted_total)
    - Validates amount consistency: discounted_total <= total
    - Validates required foreign keys (customer_id)
    - Renames discounted_total → total_amount (amount actually paid)
    """

    @property
    def domain(self) -> str:
        return "orders"

    @property
    def natural_key(self) -> str:
        return "order_id"

    @property
    def merge_key(self) -> str:
        return "order_id"

    @property
    def partition_columns(self) -> list[str]:
        return ["_silver_date"]

    @property
    def dq_rules(self) -> list[DQRule]:
        return [
            DQRule(
                name="order_id_not_null",
                description="Order ID must not be null",
                dimension=DQDimension.COMPLETENESS,
                severity=DQSeverity.CRITICAL,
                column_expression="order_id IS NOT NULL",
                error_message="Order ID is null",
            ),
            DQRule(
                name="customer_id_not_null",
                description="Customer ID must not be null",
                dimension=DQDimension.COMPLETENESS,
                severity=DQSeverity.CRITICAL,
                column_expression="customer_id IS NOT NULL",
                error_message="Order has no associated customer",
            ),
            DQRule(
                name="total_amount_positive",
                description="Total amount must be positive",
                dimension=DQDimension.VALIDITY,
                severity=DQSeverity.CRITICAL,
                column_expression="total_amount > 0",
                error_message="Total amount is not positive",
            ),
            DQRule(
                name="discounted_does_not_exceed_original",
                description="Discounted total must not exceed the original total",
                dimension=DQDimension.CONSISTENCY,
                severity=DQSeverity.WARNING,
                column_expression="total_amount <= subtotal",
                error_message="Discounted total exceeds the original cart total",
            ),
        ]

    def _clean_and_standardize(self, df: DataFrame) -> DataFrame:
        return df.select(
            F.col("order_id"),
            F.col("customer_id"),
            F.col("order_items"),
            F.col("total").alias("subtotal"),
            F.col("discounted_total").alias("total_amount"),
            (F.col("total") - F.col("discounted_total")).alias("discount_amount"),
            F.col("total_products"),
            F.col("total_quantity"),
            F.col("_row_hash"),
            F.col("_bronze_ingested_at"),
            F.col("_batch_id"),
            F.col("_source"),
        )
