from pyspark.sql import SparkSession
from pyspark.sql import functions as F
import pytest

from bronze.payments.transformer import BronzePaymentsTransformer

_BATCH_ID = "test-batch-payments"


@pytest.fixture
def raw_payments_df(spark: SparkSession):
    """Minimal raw payment (cart) records using SQL — Windows-safe."""
    return spark.sql("""
        SELECT
            1L    AS id,
            10L   AS userId,
            100.0 AS total,
            90.0  AS discountedTotal
        UNION ALL
        SELECT
            2L, 11L, 250.0, 225.0
    """)


@pytest.mark.integration
class TestBronzePaymentsTransformer:
    def test_output_schema_has_required_columns(self, spark: SparkSession, raw_payments_df) -> None:
        result = BronzePaymentsTransformer().transform(raw_payments_df, _BATCH_ID)
        expected = {
            "payment_id",
            "order_id",
            "customer_id",
            "amount_charged",
            "original_amount",
            "discount_amount",
            "_row_hash",
            "_bronze_ingested_at",
            "_ingestion_date",
            "_batch_id",
            "_source",
        }
        assert expected.issubset(set(result.columns))

    def test_payment_id_equals_cart_id(self, spark: SparkSession, raw_payments_df) -> None:
        result = BronzePaymentsTransformer().transform(raw_payments_df, _BATCH_ID)
        payment_ids = {row.payment_id for row in result.select("payment_id").collect()}
        assert payment_ids == {1, 2}

    def test_order_id_equals_payment_id(self, spark: SparkSession, raw_payments_df) -> None:
        result = BronzePaymentsTransformer().transform(raw_payments_df, _BATCH_ID)
        for row in result.collect():
            assert row["payment_id"] == row["order_id"]

    def test_amount_charged_is_discounted_total(self, spark: SparkSession, raw_payments_df) -> None:
        result = BronzePaymentsTransformer().transform(raw_payments_df, _BATCH_ID)
        row = result.filter(F.col("payment_id") == 1).first()
        assert row is not None
        assert float(row["amount_charged"]) == pytest.approx(90.0, abs=0.01)

    def test_original_amount_is_total(self, spark: SparkSession, raw_payments_df) -> None:
        result = BronzePaymentsTransformer().transform(raw_payments_df, _BATCH_ID)
        row = result.filter(F.col("payment_id") == 1).first()
        assert row is not None
        assert float(row["original_amount"]) == pytest.approx(100.0, abs=0.01)

    def test_discount_amount_is_derived(self, spark: SparkSession, raw_payments_df) -> None:
        result = BronzePaymentsTransformer().transform(raw_payments_df, _BATCH_ID)
        row = result.filter(F.col("payment_id") == 1).first()
        assert row is not None
        assert float(row["discount_amount"]) == pytest.approx(10.0, abs=0.01)

    def test_payment_status_is_completed(self, spark: SparkSession, raw_payments_df) -> None:
        result = BronzePaymentsTransformer().transform(raw_payments_df, _BATCH_ID)
        statuses = {row.payment_status for row in result.select("payment_status").collect()}
        assert statuses == {"COMPLETED"}

    def test_payment_method_is_unknown(self, spark: SparkSession, raw_payments_df) -> None:
        result = BronzePaymentsTransformer().transform(raw_payments_df, _BATCH_ID)
        methods = {row.payment_method for row in result.select("payment_method").collect()}
        assert methods == {"UNKNOWN"}

    def test_source_is_dummyjson(self, spark: SparkSession, raw_payments_df) -> None:
        result = BronzePaymentsTransformer().transform(raw_payments_df, _BATCH_ID)
        sources = {row._source for row in result.select("_source").collect()}
        assert sources == {"dummyjson"}

    def test_row_hash_is_stable_across_runs(self, spark: SparkSession, raw_payments_df) -> None:
        run1 = {
            r.payment_id: r._row_hash
            for r in BronzePaymentsTransformer().transform(raw_payments_df, _BATCH_ID).collect()
        }
        run2 = {
            r.payment_id: r._row_hash
            for r in BronzePaymentsTransformer().transform(raw_payments_df, _BATCH_ID).collect()
        }
        assert run1 == run2

    def test_record_count_matches_input(self, spark: SparkSession, raw_payments_df) -> None:
        result = BronzePaymentsTransformer().transform(raw_payments_df, _BATCH_ID)
        assert result.count() == 2
