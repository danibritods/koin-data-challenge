from typing import NamedTuple
import polars as pl

class TransformResult(NamedTuple):
    clean: pl.DataFrame
    quarantine: pl.DataFrame