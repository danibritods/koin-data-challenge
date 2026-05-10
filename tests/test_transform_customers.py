import polars as pl
import pytest
from pipeline.assets.silver.customers import _transform, OUTPUT_COLUMNS_ANALYTICS, OUTPUT_COLUMNS_OPERATIONAL
from tests.schemas import SilverCustomersAnalyticsSchema, SilverCustomersOperationalSchema


class TestFieldExtraction:
    def test_first_name(self, make_bronze_customer):
        clean, _ = _transform(make_bronze_customer(name="Ana Maria Silva"))
        assert clean["first_name"][0] == "Ana"

    def test_email_domain(self, make_bronze_customer):
        clean, _ = _transform(make_bronze_customer(email="user@empresa.com.br"))
        assert clean["email_domain"][0] == "empresa.com.br"

    def test_phone_ddd(self, make_bronze_customer):
        clean, _ = _transform(make_bronze_customer(phone="21988776655"))
        assert clean["phone_ddd"][0] == "21"

    def test_null_email_domain_is_null(self, make_bronze_customer):
        clean, _ = _transform(make_bronze_customer(email=None))
        assert clean["email_domain"][0] is None

    def test_null_phone_ddd_is_null(self, make_bronze_customer):
        clean, _ = _transform(make_bronze_customer(phone=None))
        assert clean["phone_ddd"][0] is None


class TestDeduplication:
    def test_exact_duplicates_removed(self, make_bronze_customer):
        row = make_bronze_customer()
        df = pl.concat([row, row])
        clean, quarantine = _transform(df)
        assert len(clean) == 1
        assert len(quarantine) == 0

    def test_inconsistent_duplicates_quarantined(self, make_bronze_customer):
        row_a = make_bronze_customer(customer_id="C005", email="a@test.com")
        row_b = make_bronze_customer(customer_id="C005", email="b@test.com")
        df = pl.concat([row_a, row_b])
        clean, quarantine = _transform(df)
        assert len(clean) == 0
        assert len(quarantine) == 2
        for row in quarantine["anomalies"].to_list():
            assert "inconsistent_duplicate" in row


class TestAnomalyDetection:
    def test_null_created_at_quarantined(self, make_bronze_customer):
        clean, quarantine = _transform(make_bronze_customer(created_at=None))
        assert len(clean) == 0
        assert "invalid_date" in quarantine["anomalies"][0]

    def test_invalid_status_quarantined(self, make_bronze_customer):
        clean, quarantine = _transform(make_bronze_customer(status="deleted"))
        assert len(clean) == 0
        assert "invalid_status" in quarantine["anomalies"][0]

    def test_null_cpf_hash_quarantined(self, make_bronze_customer):
        clean, quarantine = _transform(make_bronze_customer(cpf_hash=None))
        assert len(clean) == 0
        assert "missing_cpf_hash" in quarantine["anomalies"][0]

    def test_null_customer_id_quarantined(self, make_bronze_customer):
        clean, quarantine = _transform(make_bronze_customer(customer_id=None))
        assert len(clean) == 0
        assert "missing_customer_id" in quarantine["anomalies"][0]


class TestLGPDProjections:

    def test_analytics_excludes_pii(self, make_bronze_customer):
        clean, _ = _transform(make_bronze_customer())
        output = clean.select(OUTPUT_COLUMNS_ANALYTICS)
        pii_columns = {"name", "email", "phone", "cpf_hash"}
        assert pii_columns.isdisjoint(set(output.columns))

    def test_operational_includes_pii(self, make_bronze_customer):
        clean, _ = _transform(make_bronze_customer())
        output = clean.select(OUTPUT_COLUMNS_OPERATIONAL)
        assert "name" in output.columns
        assert "email" in output.columns
        assert "cpf_hash" in output.columns


class TestSchema:
    def test_analytics_output_conforms(self, make_bronze_customer):
        rows = pl.concat([
            make_bronze_customer(customer_id="C001", cpf_hash="h1"),
            make_bronze_customer(customer_id="C002", cpf_hash="h2", email="b@empresa.com.br"),
        ])
        clean, _ = _transform(rows)
        output = clean.select(OUTPUT_COLUMNS_ANALYTICS)
        SilverCustomersAnalyticsSchema.validate(output)

    def test_operational_output_conforms(self, make_bronze_customer):
        rows = pl.concat([
            make_bronze_customer(customer_id="C001", cpf_hash="h1"),
            make_bronze_customer(customer_id="C002", cpf_hash="h2", email="b@empresa.com.br"),
        ])
        clean, _ = _transform(rows)
        output = clean.select(OUTPUT_COLUMNS_OPERATIONAL)
        SilverCustomersOperationalSchema.validate(output)
