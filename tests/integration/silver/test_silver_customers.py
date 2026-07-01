from pyspark.sql import SparkSession
from pyspark.sql import functions as F
import pytest

from silver.customers.transformer import SilverCustomersTransformer


@pytest.fixture
def bronze_customers_df(spark: SparkSession):
    """Bronze customers DataFrame using SQL — Windows-safe."""
    return spark.sql("""
        SELECT
            1L           AS customer_id,
            'emily'      AS first_name,
            'johnson'    AS last_name,
            'emily@example.com'  AS email,
            '+1-555-0101'        AS phone,
            'emily_j'            AS username,
            '1990-05-15'         AS birth_date_raw,
            '123 Main St'        AS address_street,
            'Austin'             AS address_city,
            'TX'                 AS address_state,
            'US'                 AS address_country,
            '78701'              AS address_postal_code,
            'hash1'              AS _row_hash,
            CURRENT_TIMESTAMP()  AS _bronze_ingested_at,
            'test-batch'         AS _batch_id,
            'dummyjson'          AS _source
        UNION ALL
        SELECT
            2L, '  JOHN  ', 'doe', 'john@example.com',
            '+1-555-0102', 'johnd', '1985-08-22',
            '456 Oak Ave', 'Denver', 'CO', 'US', '80201',
            'hash2', CURRENT_TIMESTAMP(), 'test-batch', 'dummyjson'
    """)


@pytest.fixture
def bronze_customers_duplicate_df(spark: SparkSession):
    """Two records for same customer — older and newer ingestion."""
    return spark.sql("""
        SELECT
            1L AS customer_id,
            'emily' AS first_name, 'johnson' AS last_name,
            'emily@example.com' AS email, '+1-555-0101' AS phone,
            'emily_j' AS username, '1990-05-15' AS birth_date_raw,
            '123 Main' AS address_street, 'Austin' AS address_city,
            'TX' AS address_state, 'US' AS address_country, '78701' AS address_postal_code,
            'hash_old' AS _row_hash,
            TIMESTAMP('2026-01-01 00:00:00') AS _bronze_ingested_at,
            'batch-1' AS _batch_id, 'dummyjson' AS _source
        UNION ALL
        SELECT
            1L, 'emily', 'johnson',
            'emily_new@example.com', '+1-555-0101',
            'emily_j', '1990-05-15',
            '123 Main', 'Austin', 'TX', 'US', '78701',
            'hash_new', TIMESTAMP('2026-02-01 00:00:00'),
            'batch-2', 'dummyjson'
    """)


@pytest.mark.integration
class TestSilverCustomersTransformer:
    def test_output_schema_has_required_columns(self, spark: SparkSession, bronze_customers_df) -> None:
        result, _ = SilverCustomersTransformer().transform(bronze_customers_df)
        expected = {
            "customer_id",
            "first_name",
            "last_name",
            "full_name",
            "email",
            "phone",
            "username",
            "birth_date",
            "address_city",
            "address_state",
            "address_country",
            "_is_valid",
            "_dq_flags",
            "_silver_processed_at",
            "_silver_date",
        }
        assert expected.issubset(set(result.columns))

    def test_full_name_uses_normalized_first_and_last(self, spark: SparkSession, bronze_customers_df) -> None:
        result, _ = SilverCustomersTransformer().transform(bronze_customers_df)
        row = result.filter(F.col("customer_id") == 1).first()
        assert row is not None
        assert row["full_name"] == "Emily Johnson"

    def test_full_name_trims_whitespace_from_input(self, spark: SparkSession, bronze_customers_df) -> None:
        result, _ = SilverCustomersTransformer().transform(bronze_customers_df)
        row = result.filter(F.col("customer_id") == 2).first()
        assert row is not None
        assert row["full_name"] == "John Doe"

    def test_first_name_is_title_cased(self, spark: SparkSession, bronze_customers_df) -> None:
        result, _ = SilverCustomersTransformer().transform(bronze_customers_df)
        row = result.filter(F.col("customer_id") == 1).first()
        assert row is not None
        assert row["first_name"] == "Emily"

    def test_email_is_lowercased(self, spark: SparkSession, bronze_customers_df) -> None:
        result, _ = SilverCustomersTransformer().transform(bronze_customers_df)
        row = result.filter(F.col("customer_id") == 1).first()
        assert row is not None
        assert row["email"] == "emily@example.com"

    def test_birth_date_is_parsed(self, spark: SparkSession, bronze_customers_df) -> None:
        result, _ = SilverCustomersTransformer().transform(bronze_customers_df)
        row = result.filter(F.col("customer_id") == 1).first()
        assert row is not None
        assert row["birth_date"] is not None

    def test_deduplicates_by_customer_id_keeps_latest(self, spark: SparkSession, bronze_customers_duplicate_df) -> None:
        result, _ = SilverCustomersTransformer().transform(bronze_customers_duplicate_df)
        assert result.count() == 1
        row = result.first()
        assert row is not None
        assert row["email"] == "emily_new@example.com"

    def test_valid_data_passes_dq(self, spark: SparkSession, bronze_customers_df) -> None:
        result, metrics = SilverCustomersTransformer().transform(bronze_customers_df)
        critical_metrics = [m for m in metrics if m.rule_name == "customer_id_not_null"]
        assert all(m.failed_count == 0 for m in critical_metrics)
        assert result.filter(~F.col("_is_valid")).count() == 0
