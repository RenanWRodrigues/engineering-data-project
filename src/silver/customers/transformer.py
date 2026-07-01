from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from shared.quality.rules import DQDimension, DQRule, DQSeverity
from silver.base import SilverTransformer

_EMAIL_PATTERN = r"^[a-zA-Z0-9._%+\-]+@[a-zA-Z0-9.\-]+\.[a-zA-Z]{2,}$"
_DATE_FORMAT = "yyyy-MM-dd"


class SilverCustomersTransformer(SilverTransformer):
    """Cleans and validates Bronze customer records for the Silver layer.

    - Normalizes email to lowercase
    - Parses birth_date from raw string
    - Derives full_name from first_name + last_name
    - Validates email format and required fields
    """

    @property
    def domain(self) -> str:
        return "customers"

    @property
    def natural_key(self) -> str:
        return "customer_id"

    @property
    def merge_key(self) -> str:
        return "customer_id"

    @property
    def partition_columns(self) -> list[str]:
        return ["_silver_date"]

    @property
    def dq_rules(self) -> list[DQRule]:
        return [
            DQRule(
                name="customer_id_not_null",
                description="Customer ID must not be null",
                dimension=DQDimension.COMPLETENESS,
                severity=DQSeverity.CRITICAL,
                column_expression="customer_id IS NOT NULL",
                error_message="Customer ID is null",
            ),
            DQRule(
                name="email_not_null",
                description="Email must not be null",
                dimension=DQDimension.COMPLETENESS,
                severity=DQSeverity.CRITICAL,
                column_expression="email IS NOT NULL AND LENGTH(TRIM(email)) > 0",
                error_message="Customer email is null or empty",
            ),
            DQRule(
                name="email_valid_format",
                description="Email must match standard format",
                dimension=DQDimension.VALIDITY,
                severity=DQSeverity.WARNING,
                column_expression=f"email RLIKE '{_EMAIL_PATTERN}'",
                error_message="Customer email does not match expected format",
            ),
            DQRule(
                name="first_name_not_null",
                description="First name must not be null",
                dimension=DQDimension.COMPLETENESS,
                severity=DQSeverity.WARNING,
                column_expression="first_name IS NOT NULL",
                error_message="Customer first name is null",
            ),
        ]

    def _clean_and_standardize(self, df: DataFrame) -> DataFrame:
        normalized_first = F.initcap(F.trim(F.col("first_name")))
        normalized_last = F.initcap(F.trim(F.col("last_name")))
        return df.select(
            F.col("customer_id"),
            normalized_first.alias("first_name"),
            normalized_last.alias("last_name"),
            F.concat_ws(" ", normalized_first, normalized_last).alias("full_name"),
            F.lower(F.trim(F.col("email"))).alias("email"),
            F.trim(F.col("phone")).alias("phone"),
            F.lower(F.trim(F.col("username"))).alias("username"),
            F.to_date(F.col("birth_date_raw"), _DATE_FORMAT).alias("birth_date"),
            F.trim(F.col("address_street")).alias("address_street"),
            F.trim(F.col("address_city")).alias("address_city"),
            F.trim(F.col("address_state")).alias("address_state"),
            F.trim(F.col("address_country")).alias("address_country"),
            F.trim(F.col("address_postal_code")).alias("address_postal_code"),
            F.col("_row_hash"),
            F.col("_bronze_ingested_at"),
            F.col("_batch_id"),
            F.col("_source"),
        )
