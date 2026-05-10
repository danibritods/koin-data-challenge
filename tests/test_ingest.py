import polars as pl
import pytest
from pathlib import Path
from pipeline.ingest import _ingest


@pytest.fixture
def raw_csv(tmp_path):
    """Creates a minimal CSV in a temp dir and returns (raw_dir, filename, target)."""
    content = "id,name,value\n1,Alice,100\n2,Bob,200\n"
    filename = "test_source.csv"
    (tmp_path / filename).write_text(content)
    return tmp_path, filename, "test_asset"


class TestIngest:
    def test_all_columns_read_as_string(self, raw_csv, tmp_path, monkeypatch):
        raw_dir, filename, target = raw_csv
        bronze_dir = tmp_path / "bronze"
        bronze_dir.mkdir()
        monkeypatch.setattr("pipeline.ingest.RAW_DIR", raw_dir)
        monkeypatch.setattr("pipeline.ingest.BRONZE_DIR", bronze_dir)

        df = _ingest(filename, target)
        assert all(dtype == pl.String for dtype in df.dtypes)

    def test_lineage_columns_added(self, raw_csv, tmp_path, monkeypatch):
        raw_dir, filename, target = raw_csv
        bronze_dir = tmp_path / "bronze"
        bronze_dir.mkdir()
        monkeypatch.setattr("pipeline.ingest.RAW_DIR", raw_dir)
        monkeypatch.setattr("pipeline.ingest.BRONZE_DIR", bronze_dir)

        df = _ingest(filename, target)
        assert "_source_file" in df.columns
        assert "_ingested_at" in df.columns
        assert df["_source_file"][0] == target

    def test_row_count_preserved(self, raw_csv, tmp_path, monkeypatch):
        raw_dir, filename, target = raw_csv
        bronze_dir = tmp_path / "bronze"
        bronze_dir.mkdir()
        monkeypatch.setattr("pipeline.ingest.RAW_DIR", raw_dir)
        monkeypatch.setattr("pipeline.ingest.BRONZE_DIR", bronze_dir)

        df = _ingest(filename, target)
        assert len(df) == 2

    def test_output_is_parquet(self, raw_csv, tmp_path, monkeypatch):
        raw_dir, filename, target = raw_csv
        bronze_dir = tmp_path / "bronze"
        bronze_dir.mkdir()
        monkeypatch.setattr("pipeline.ingest.RAW_DIR", raw_dir)
        monkeypatch.setattr("pipeline.ingest.BRONZE_DIR", bronze_dir)

        _ingest(filename, target)
        output_path = bronze_dir / f"{target}.parquet"
        assert output_path.exists()

        reloaded = pl.read_parquet(output_path)
        assert len(reloaded) == 2

    def test_original_columns_preserved(self, raw_csv, tmp_path, monkeypatch):
        raw_dir, filename, target = raw_csv
        bronze_dir = tmp_path / "bronze"
        bronze_dir.mkdir()
        monkeypatch.setattr("pipeline.ingest.RAW_DIR", raw_dir)
        monkeypatch.setattr("pipeline.ingest.BRONZE_DIR", bronze_dir)

        df = _ingest(filename, target)
        assert "id" in df.columns
        assert "name" in df.columns
        assert "value" in df.columns
