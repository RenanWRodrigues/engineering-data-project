"""Unit tests for Bronze transformer properties.

All properties are pure Python — no Spark session required. These tests act
as a regression guard: a wrong merge_key or partition_columns change would
silently corrupt the Delta MERGE without failing the pipeline.
"""

import pytest

from bronze.customers.transformer import BronzeCustomersTransformer
from bronze.orders.transformer import BronzeOrdersTransformer
from bronze.payments.transformer import BronzePaymentsTransformer
from bronze.products.transformer import BronzeProductsTransformer


@pytest.mark.unit
class TestBronzeOrdersTransformerProperties:
    def setup_method(self) -> None:
        self.transformer = BronzeOrdersTransformer()

    def test_domain_is_orders(self) -> None:
        assert self.transformer.domain == "orders"

    def test_source_is_dummyjson(self) -> None:
        assert self.transformer.source == "dummyjson"

    def test_merge_key_is_order_id(self) -> None:
        assert self.transformer.merge_key == "order_id"

    def test_partition_columns_contains_ingestion_date(self) -> None:
        assert "_ingestion_date" in self.transformer.partition_columns

    def test_hash_columns_includes_business_fields(self) -> None:
        cols = self.transformer.hash_columns
        assert "order_id" in cols
        assert "customer_id" in cols
        assert "total" in cols

    def test_hash_columns_excludes_metadata(self) -> None:
        cols = self.transformer.hash_columns
        assert "_bronze_ingested_at" not in cols
        assert "_batch_id" not in cols


@pytest.mark.unit
class TestBronzeProductsTransformerProperties:
    def setup_method(self) -> None:
        self.transformer = BronzeProductsTransformer()

    def test_domain_is_products(self) -> None:
        assert self.transformer.domain == "products"

    def test_source_is_fakestoreapi(self) -> None:
        assert self.transformer.source == "fakestoreapi"

    def test_merge_key_is_product_id(self) -> None:
        assert self.transformer.merge_key == "product_id"

    def test_partition_columns_contains_ingestion_date(self) -> None:
        assert "_ingestion_date" in self.transformer.partition_columns

    def test_hash_columns_includes_price_and_category(self) -> None:
        cols = self.transformer.hash_columns
        assert "product_id" in cols
        assert "price" in cols
        assert "category" in cols


@pytest.mark.unit
class TestBronzeCustomersTransformerProperties:
    def setup_method(self) -> None:
        self.transformer = BronzeCustomersTransformer()

    def test_domain_is_customers(self) -> None:
        assert self.transformer.domain == "customers"

    def test_source_is_dummyjson(self) -> None:
        assert self.transformer.source == "dummyjson"

    def test_merge_key_is_customer_id(self) -> None:
        assert self.transformer.merge_key == "customer_id"

    def test_partition_columns_contains_ingestion_date(self) -> None:
        assert "_ingestion_date" in self.transformer.partition_columns

    def test_hash_columns_includes_email(self) -> None:
        cols = self.transformer.hash_columns
        assert "customer_id" in cols
        assert "email" in cols


@pytest.mark.unit
class TestBronzePaymentsTransformerProperties:
    def setup_method(self) -> None:
        self.transformer = BronzePaymentsTransformer()

    def test_domain_is_payments(self) -> None:
        assert self.transformer.domain == "payments"

    def test_source_is_dummyjson(self) -> None:
        assert self.transformer.source == "dummyjson"

    def test_merge_key_is_payment_id(self) -> None:
        assert self.transformer.merge_key == "payment_id"

    def test_partition_columns_contains_ingestion_date(self) -> None:
        assert "_ingestion_date" in self.transformer.partition_columns

    def test_hash_columns_includes_amount_charged(self) -> None:
        cols = self.transformer.hash_columns
        assert "payment_id" in cols
        assert "amount_charged" in cols


@pytest.mark.unit
def test_all_bronze_transformers_have_distinct_domains() -> None:
    transformers = [
        BronzeOrdersTransformer(),
        BronzeProductsTransformer(),
        BronzeCustomersTransformer(),
        BronzePaymentsTransformer(),
    ]
    domains = [t.domain for t in transformers]
    assert len(domains) == len(set(domains)), "Two Bronze transformers share the same domain"


@pytest.mark.unit
def test_all_bronze_transformers_have_distinct_merge_keys_within_domain() -> None:
    orders = BronzeOrdersTransformer()
    payments = BronzePaymentsTransformer()
    assert orders.merge_key != payments.merge_key, (
        "orders and payments share a merge_key — Delta MERGE would overwrite the wrong records"
    )
