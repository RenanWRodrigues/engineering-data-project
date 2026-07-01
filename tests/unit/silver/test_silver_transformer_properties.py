"""Unit tests for Silver transformer properties.

All properties are pure Python — no Spark session required. These tests guard
the DQ contracts: if a DQ rule is accidentally removed, the pipeline would
silently pass invalid records to the Silver layer.
"""

import pytest

from shared.quality.rules import DQSeverity
from silver.customers.transformer import SilverCustomersTransformer
from silver.orders.transformer import SilverOrdersTransformer
from silver.payments.transformer import SilverPaymentsTransformer
from silver.products.transformer import SilverProductsTransformer


@pytest.mark.unit
class TestSilverOrdersTransformerProperties:
    def setup_method(self) -> None:
        self.transformer = SilverOrdersTransformer()

    def test_domain_is_orders(self) -> None:
        assert self.transformer.domain == "orders"

    def test_natural_key_is_order_id(self) -> None:
        assert self.transformer.natural_key == "order_id"

    def test_merge_key_is_order_id(self) -> None:
        assert self.transformer.merge_key == "order_id"

    def test_natural_key_matches_merge_key(self) -> None:
        assert self.transformer.natural_key == self.transformer.merge_key

    def test_partition_columns_contains_silver_date(self) -> None:
        assert "_silver_date" in self.transformer.partition_columns

    def test_has_critical_dq_rules(self) -> None:
        critical = [r for r in self.transformer.dq_rules if r.severity == DQSeverity.CRITICAL]
        assert len(critical) >= 1, "Orders transformer must have at least one CRITICAL DQ rule"

    def test_order_id_not_null_rule_exists(self) -> None:
        rule_names = [r.name for r in self.transformer.dq_rules]
        assert "order_id_not_null" in rule_names

    def test_total_amount_positive_rule_exists(self) -> None:
        rule_names = [r.name for r in self.transformer.dq_rules]
        assert "total_amount_positive" in rule_names


@pytest.mark.unit
class TestSilverProductsTransformerProperties:
    def setup_method(self) -> None:
        self.transformer = SilverProductsTransformer()

    def test_domain_is_products(self) -> None:
        assert self.transformer.domain == "products"

    def test_natural_key_is_product_id(self) -> None:
        assert self.transformer.natural_key == "product_id"

    def test_merge_key_is_product_id(self) -> None:
        assert self.transformer.merge_key == "product_id"

    def test_partition_columns_contains_silver_date(self) -> None:
        assert "_silver_date" in self.transformer.partition_columns

    def test_price_positive_rule_is_critical(self) -> None:
        rules = {r.name: r for r in self.transformer.dq_rules}
        assert "price_positive" in rules
        assert rules["price_positive"].severity == DQSeverity.CRITICAL

    def test_has_at_least_one_warning_rule(self) -> None:
        warnings = [r for r in self.transformer.dq_rules if r.severity == DQSeverity.WARNING]
        assert len(warnings) >= 1


@pytest.mark.unit
class TestSilverCustomersTransformerProperties:
    def setup_method(self) -> None:
        self.transformer = SilverCustomersTransformer()

    def test_domain_is_customers(self) -> None:
        assert self.transformer.domain == "customers"

    def test_natural_key_is_customer_id(self) -> None:
        assert self.transformer.natural_key == "customer_id"

    def test_merge_key_is_customer_id(self) -> None:
        assert self.transformer.merge_key == "customer_id"

    def test_partition_columns_contains_silver_date(self) -> None:
        assert "_silver_date" in self.transformer.partition_columns

    def test_customer_id_not_null_rule_is_critical(self) -> None:
        rules = {r.name: r for r in self.transformer.dq_rules}
        assert "customer_id_not_null" in rules
        assert rules["customer_id_not_null"].severity == DQSeverity.CRITICAL

    def test_email_not_null_rule_is_critical(self) -> None:
        rules = {r.name: r for r in self.transformer.dq_rules}
        assert "email_not_null" in rules
        assert rules["email_not_null"].severity == DQSeverity.CRITICAL

    def test_email_format_rule_is_warning(self) -> None:
        rules = {r.name: r for r in self.transformer.dq_rules}
        assert "email_valid_format" in rules
        assert rules["email_valid_format"].severity == DQSeverity.WARNING


@pytest.mark.unit
class TestSilverPaymentsTransformerProperties:
    def setup_method(self) -> None:
        self.transformer = SilverPaymentsTransformer()

    def test_domain_is_payments(self) -> None:
        assert self.transformer.domain == "payments"

    def test_natural_key_is_payment_id(self) -> None:
        assert self.transformer.natural_key == "payment_id"

    def test_merge_key_is_payment_id(self) -> None:
        assert self.transformer.merge_key == "payment_id"

    def test_partition_columns_contains_silver_date(self) -> None:
        assert "_silver_date" in self.transformer.partition_columns

    def test_payment_id_not_null_rule_is_critical(self) -> None:
        rules = {r.name: r for r in self.transformer.dq_rules}
        assert "payment_id_not_null" in rules
        assert rules["payment_id_not_null"].severity == DQSeverity.CRITICAL

    def test_amount_charged_positive_rule_is_critical(self) -> None:
        rules = {r.name: r for r in self.transformer.dq_rules}
        assert "amount_charged_positive" in rules
        assert rules["amount_charged_positive"].severity == DQSeverity.CRITICAL

    def test_payment_status_valid_rule_is_warning(self) -> None:
        rules = {r.name: r for r in self.transformer.dq_rules}
        assert "payment_status_valid" in rules
        assert rules["payment_status_valid"].severity == DQSeverity.WARNING


@pytest.mark.unit
def test_all_silver_transformers_have_distinct_domains() -> None:
    transformers = [
        SilverOrdersTransformer(),
        SilverProductsTransformer(),
        SilverCustomersTransformer(),
        SilverPaymentsTransformer(),
    ]
    domains = [t.domain for t in transformers]
    assert len(domains) == len(set(domains)), "Two Silver transformers share the same domain"


@pytest.mark.unit
def test_all_silver_transformers_have_dq_rules() -> None:
    transformers = [
        SilverOrdersTransformer(),
        SilverProductsTransformer(),
        SilverCustomersTransformer(),
        SilverPaymentsTransformer(),
    ]
    for transformer in transformers:
        assert len(transformer.dq_rules) > 0, f"{transformer.domain} has no DQ rules"


@pytest.mark.unit
def test_all_silver_dq_rules_have_non_empty_expressions() -> None:
    transformers = [
        SilverOrdersTransformer(),
        SilverProductsTransformer(),
        SilverCustomersTransformer(),
        SilverPaymentsTransformer(),
    ]
    for transformer in transformers:
        for rule in transformer.dq_rules:
            assert rule.column_expression.strip(), (
                f"Rule '{rule.name}' in domain '{transformer.domain}' has an empty column_expression"
            )
