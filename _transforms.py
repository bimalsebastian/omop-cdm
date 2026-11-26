# Databricks notebook source
# MAGIC %md
# MAGIC # Shared transforms
# MAGIC Value-level functions used by the config-driven ingest (`15-ingest-from-dictionary`). Include with `%run ./_transforms`. A source dictionary names them per column; adding a feed with a new quirk means adding a function here once, not writing a new ingest notebook.
# MAGIC
# MAGIC | Name | Use in the source dictionary | Effect |
# MAGIC |---|---|---|
# MAGIC | `nfkc` | `"normalise": ["nfkc"]` | Unicode NFKC: full-width ASCII to half-width, half-width katakana to full-width |
# MAGIC | `trim`, `upper`, `lower` | `"normalise": [...]` | as named |
# MAGIC | `icd10_omop` | `"transform": "icd10_omop"` | ICD-10 as delivered (`E119`, `I50-`, `Ｅ１１９`) to the OMOP concept_code format (`E11.9`, `I50`) |
# MAGIC | `jp_era` | `"formats": ["jp_era", ...]` | Japanese-era dates `R050412` (令和5年4月12日), `H300101`, `S640107` |
# MAGIC | Java date patterns | `"formats": ["yyyyMMdd", "yyyyMM"]` | tried in order; `yyyyMM` gives the first day of the month |
# MAGIC
# MAGIC Typed parsing never fails a run on a bad value (ANSI-safe `try_*` functions): an unparseable value becomes NULL and is counted in `meta_schema.ingest_log`.

# COMMAND ----------

import re
import unicodedata
from datetime import date

from pyspark.sql import functions as F
from pyspark.sql import types as T


@F.udf(T.StringType())
def udf_nfkc(s):
    return unicodedata.normalize("NFKC", s) if s is not None else None


@F.udf(T.StringType())
def udf_icd10_omop(s):
    if s is None:
        return None
    c = re.sub(r"[-.\s]", "", unicodedata.normalize("NFKC", s).upper())
    if not c:
        return None
    return c if len(c) <= 3 else f"{c[:3]}.{c[3:]}"


@F.udf(T.DateType())
def udf_jp_era_date(s):
    """Japanese era compact dates: R (令和, 2019-05-01 onward), H (平成), S (昭和) + YYMMDD."""
    if s is None:
        return None
    m = re.fullmatch(r"([RHS])(\d{2})(\d{2})(\d{2})", unicodedata.normalize("NFKC", s).strip())
    if not m:
        return None
    base = {"R": 2018, "H": 1988, "S": 1925}[m.group(1)]
    try:
        return date(base + int(m.group(2)), int(m.group(3)), int(m.group(4)))
    except ValueError:
        return None


NORMALISERS = {
    "nfkc": udf_nfkc,
    "trim": F.trim,
    "upper": F.upper,
    "lower": F.lower,
}
TRANSFORMS = {
    "icd10_omop": udf_icd10_omop,
}
TYPES = {"string": "STRING", "int": "INT", "bigint": "BIGINT", "double": "DOUBLE", "decimal": "DECIMAL(38,6)",
         "boolean": "BOOLEAN", "date": "DATE", "timestamp": "TIMESTAMP"}


def string_value(col, cdef):
    """Normalise and transform a raw string column as the dictionary says; empty strings become NULL."""
    v = F.when(F.trim(col) == "", F.lit(None)).otherwise(col)
    for n in cdef.get("normalise", []):
        if n not in NORMALISERS:
            raise ValueError(f"unknown normaliser {n!r}; add it to _transforms.NORMALISERS")
        v = NORMALISERS[n](v)
    if cdef.get("transform"):
        if cdef["transform"] not in TRANSFORMS:
            raise ValueError(f"unknown transform {cdef['transform']!r}; add it to _transforms.TRANSFORMS")
        v = TRANSFORMS[cdef["transform"]](v)
    return v


def typed_value(name, dtype, formats=None):
    """Parse the string column `name` into `dtype` with try_* functions. Unparseable values become NULL."""
    dtype = (dtype or "string").lower()
    if dtype not in TYPES:
        raise ValueError(f"unsupported type {dtype!r}; use one of {sorted(TYPES)}")
    c = f"`{name}`"
    if dtype == "string":
        return F.col(c)
    if dtype in ("date", "timestamp"):
        parts = []
        for f in formats or []:
            if f == "jp_era":
                p = udf_jp_era_date(F.col(c))
                parts.append(p if dtype == "date" else p.cast("timestamp"))
            else:
                p = F.expr(f"try_to_timestamp({c}, '{f}')")
                parts.append(p.cast("date") if dtype == "date" else p)
        parts.append(F.expr(f"try_cast({c} AS {TYPES[dtype]})"))
        return F.coalesce(*parts)
    return F.expr(f"try_cast({c} AS {TYPES[dtype]})")
