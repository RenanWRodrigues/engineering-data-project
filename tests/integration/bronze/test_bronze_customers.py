from pyspark.sql import SparkSession
from pyspark.sql import functions as F
import pytest

from bronze.customers.transformer import BronzeCustomersTransformer

_BATCH_ID = "test-batch-customers"


@pytest.fixture
def raw_customers_df(spark: SparkSession):
    """Minimal raw customers using SQL — Windows-safe (no Python worker needed)."""
    return spark.sql("""
        SELECT
            1L          AS id,
            'Alice'     AS firstName,
            'Smith'     AS lastName,
            'alice@example.com' AS email,
            '+1-555-0001'       AS phone,
            'alice_s'           AS username,
            '1988-03-12'        AS birthDate,
            NAMED_STRUCT(
                'address', '10 Elm St',
                'city', 'Boston',
                'state', 'MA',
                'country', 'US',
                'postalCode', '02101'
            ) AS address
        UNION ALL
        SELECT
            2L, 'Bob', 'Jones', 'bob@example.com',
            '+1-555-0002', 'bjones', '1992-07-25',
            NAMED_STRUCT('address', '20 Oak Ave', 'city', 'Seattle', 'state', 'WA', 'country', 'US', 'postalCode', '98101')
    """)


@pytest.mark.integration
class TestBronzeCustomersTransformer:
    def test_output_schema_has_required_columns(self, spark: SparkSession, raw_customers_df) -> None:
        result = BronzeCustomersTransformer().transform(raw_customers_df, _BATCH_ID)
        expected = {
            "customer_id",
            "first_name",
            "last_name",
            "email",
            "phone",
            "username",
            "birth_date_raw",
            "address_street",
            "address_city",
            "address_state",
            "address_country",
            "address_postal_code",
            "_row_hash",
            "_bronze_ingested_at",
            "_ingestion_date",
            "_batch_id",
            "_source",
        }
        assert expected.issubset(set(result.columns))

    def test_maps_id_to_customer_id(self, spark: SparkSession, raw_customers_df) -> None:
        result = BronzeCustomersTransformer().transform(raw_customers_df, _BATCH_ID)
        customer_ids = {row.customer_id for row in result.select("customer_id").collect()}
        assert customer_ids == {1, 2}

    def test_flattens_address_struct(self, spark: SparkSession, raw_customers_df) -> None:
        result = BronzeCustomersTransformer().transform(raw_customers_df, _BATCH_ID)
        row = result.filter(F.col("customer_id") == 1).first()
        assert row is not None
        assert row["address_street"] == "10 Elm St"
        assert row["address_city"] == "Boston"
        assert row["address_state"] == "MA"
        assert row["address_postal_code"] == "02101"

    def test_renames_first_and_last_name_fields(self, spark: SparkSession, raw_customers_df) -> None:
        result = BronzeCustomersTransformer().transform(raw_customers_df, _BATCH_ID)
        assert "first_name" in result.columns
        assert "last_name" in result.columns
        assert "firstName" not in result.columns
        assert "lastName" not in result.columns

    def test_preserves_birth_date_as_raw_string(self, spark: SparkSession, raw_customers_df) -> None:
        result = BronzeCustomersTransformer().transform(raw_customers_df, _BATCH_ID)
        row = result.filter(F.col("customer_id") == 1).first()
        assert row is not None
        assert row["birth_date_raw"] == "1988-03-12"

    def test_source_is_dummyjson(self, spark: SparkSession, raw_customers_df) -> None:
        result = BronzeCustomersTransformer().transform(raw_customers_df, _BATCH_ID)
        sources = {row._source for row in result.select("_source").collect()}
        assert sources == {"dummyjson"}

    def test_batch_id_is_propagated(self, spark: SparkSession, raw_customers_df) -> None:
        result = BronzeCustomersTransformer().transform(raw_customers_df, _BATCH_ID)
        batch_ids = {row._batch_id for row in result.select("_batch_id").collect()}
        assert batch_ids == {_BATCH_ID}

    def test_row_hash_is_populated(self, spark: SparkSession, raw_customers_df) -> None:
        result = BronzeCustomersTransformer().transform(raw_customers_df, _BATCH_ID)
        null_hashes = result.filter(F.col("_row_hash").isNull()).count()
        assert null_hashes == 0

    def test_row_hash_is_stable_across_runs(self, spark: SparkSession, raw_customers_df) -> None:
        run1 = {
            r.customer_id: r._row_hash
            for r in BronzeCustomersTransformer().transform(raw_customers_df, _BATCH_ID).collect()
        }
        run2 = {
            r.customer_id: r._row_hash
            for r in BronzeCustomersTransformer().transform(raw_customers_df, _BATCH_ID).collect()
        }
        assert run1 == run2

    def test_row_hash_changes_when_email_changes(self, spark: SparkSession, raw_customers_df) -> None:
        result1 = BronzeCustomersTransformer().transform(raw_customers_df, _BATCH_ID)
        hash1 = result1.filter(F.col("customer_id") == 1).first()["_row_hash"]

        modified = raw_customers_df.withColumn(
            "email",
            F.when(F.col("id") == 1, F.lit("newalice@example.com")).otherwise(F.col("email")),
        )
        result2 = BronzeCustomersTransformer().transform(modified, _BATCH_ID)
        hash2 = result2.filter(F.col("customer_id") == 1).first()["_row_hash"]

        assert hash1 != hash2

    def test_record_count_matches_input(self, spark: SparkSession, raw_customers_df) -> None:
        result = BronzeCustomersTransformer().transform(raw_customers_df, _BATCH_ID)
        assert result.count() == 2
