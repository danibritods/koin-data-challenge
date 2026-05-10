import polars as pl
import pytest
from pipeline.assets.silver.orders import _transform
from tests.schemas import SilverOrdersSchema


class TestDateParsing:
    def test_iso_format(self, make_bronze_order):
        from datetime import date
        df = make_bronze_order(order_date="2024-01-15")
        clean, _ = _transform(df)
        assert clean["order_date_clean"].dtype == pl.Date
        assert clean["order_date_clean"][0] == date(2024, 1, 15)

    def test_slash_ymd_format(self, make_bronze_order):
        df = make_bronze_order(order_date="2024/02/20")
        clean, _ = _transform(df)
        assert clean["order_date_clean"][0] is not None

    def test_slash_dmy_format(self, make_bronze_order):
        df = make_bronze_order(order_date="15/03/2024")
        clean, _ = _transform(df)
        assert clean["order_date_clean"][0] is not None

    def test_invalid_date_quarantined(self, make_bronze_order):
        df = make_bronze_order(order_date="not-a-date")
        clean, quarantine = _transform(df)
        assert len(clean) == 0
        assert len(quarantine) == 1
        assert "invalid_date" in quarantine["anomalies"][0]


class TestAmountParsing:
    def test_dot_decimal(self, make_bronze_order):
        df = make_bronze_order(amount="100.50")
        clean, _ = _transform(df)
        assert float(clean["amount_clean"][0]) == 100.50

    def test_comma_decimal(self, make_bronze_order):
        df = make_bronze_order(amount="73,18")
        clean, _ = _transform(df)
        assert float(clean["amount_clean"][0]) == 73.18

    def test_null_amount_quarantined(self, make_bronze_order):
        df = make_bronze_order(amount=None)
        clean, quarantine = _transform(df)
        assert len(clean) == 0
        assert "missing_amount" in quarantine["anomalies"][0]

    def test_negative_amount_quarantined(self, make_bronze_order):
        df = make_bronze_order(amount="-476.93")
        clean, quarantine = _transform(df)
        assert len(clean) == 0
        assert "negative_amount" in quarantine["anomalies"][0]


class TestDeduplication:
    def test_exact_duplicates_removed(self, make_bronze_order):
        row = make_bronze_order()
        df = pl.concat([row, row])
        clean, quarantine = _transform(df)
        assert len(clean) == 1
        assert len(quarantine) == 0

    def test_inconsistent_duplicates_quarantined(self, make_bronze_order):
        row_a = make_bronze_order(order_id="O076", amount="550.98")
        row_b = make_bronze_order(order_id="O076", amount="999.99")
        df = pl.concat([row_a, row_b])
        clean, quarantine = _transform(df)
        assert len(clean) == 0
        assert len(quarantine) == 2
        for row in quarantine["anomalies"].to_list():
            assert "inconsistent_duplicate" in row


class TestCategoricalValidation:
    def test_valid_status_passes(self, make_bronze_order):
        for status in ("paid", "refunded", "cancelled"):
            clean, _ = _transform(make_bronze_order(status=status))
            assert len(clean) == 1

    def test_invalid_status_quarantined(self, make_bronze_order):
        clean, quarantine = _transform(make_bronze_order(status="unknown_status"))
        assert len(clean) == 0
        assert "invalid_status" in quarantine["anomalies"][0]

    def test_valid_payment_methods_pass(self, make_bronze_order):
        for method in ("debit_card", "credit_card", "pix", "boleto"):
            clean, _ = _transform(make_bronze_order(payment_method=method))
            assert len(clean) == 1

    def test_invalid_payment_method_quarantined(self, make_bronze_order):
        clean, quarantine = _transform(make_bronze_order(payment_method="crypto"))
        assert len(clean) == 0
        assert "invalid_payment_method" in quarantine["anomalies"][0]


class TestMultipleAnomalies:
    def test_multiple_problems_all_recorded(self, make_bronze_order):
        df = make_bronze_order(amount=None, order_date="bad", status="nope")
        _, quarantine = _transform(df)
        anomalies = quarantine["anomalies"][0]
        assert "missing_amount" in anomalies
        assert "invalid_date" in anomalies
        assert "invalid_status" in anomalies


class TestSchema:
    def test_clean_output_conforms_to_schema(self, make_bronze_order):
        rows = pl.concat([
            make_bronze_order(order_id="O001", amount="100.00", payment_method="pix", status="paid"),
            make_bronze_order(order_id="O002", amount="200.50", payment_method="credit_card", status="refunded"),
        ])
        clean, _ = _transform(rows)

        from pipeline.assets.silver.orders import OUTPUT_COLUMNS
        output = clean.select(OUTPUT_COLUMNS)

        SilverOrdersSchema.validate(output)
