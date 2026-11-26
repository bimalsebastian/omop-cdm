# Databricks notebook source
# MAGIC %md
# MAGIC You may find this series of notebooks at https://github.com/databricks-industry-solutions/omop-cdm. For more information about this solution accelerator, visit https://www.databricks.com/blog/2021/07/19/unlocking-the-power-of-health-data-with-a-modern-data-lakehouse.html.

# COMMAND ----------

# MAGIC %md
# MAGIC # Download the synthetic EHR data and the OMOP vocabulary into a UC Volume
# MAGIC The accelerator's public datasets live in the `hls-eng-data-public` S3 bucket:
# MAGIC
# MAGIC | Data | Bucket prefix | Size (gzip) |
# MAGIC |---|---|---|
# MAGIC | Synthea synthetic patients, ~90K, US-wide (Synthea 3.x CSV layout) | `data/rwe/all-states-90K/` | ~0.9 GB |
# MAGIC | OMOP standardized vocabulary extract from Athena (Dec 2021) | `data/rwe/omop-vocabs/` | ~0.9 GB |
# MAGIC
# MAGIC Serverless compute cannot read arbitrary `s3://` paths without a Unity Catalog external location, so this notebook copies the
# MAGIC public objects over HTTPS into the landing volume. It is idempotent: files that already exist with the same size are skipped.
# MAGIC
# MAGIC **Bring your own vocabulary.** For real work, download a current vocabulary bundle from [Athena](https://athena.ohdsi.org)
# MAGIC (it requires a free account and licence acceptance for some vocabularies) and upload the CSV files to `<landing volume>/vocab/`.
# MAGIC Then set `download_vocab` to `false`.

# COMMAND ----------

# MAGIC %run ./_config

# COMMAND ----------

dbutils.widgets.text("synthea_prefix", "data/rwe/all-states-90K/", "10 synthea_prefix")
dbutils.widgets.dropdown("download_synthea", "true", ["true", "false"], "11 download_synthea")
dbutils.widgets.dropdown("download_vocab", "true", ["true", "false"], "12 download_vocab")

BUCKET_URL = "https://hls-eng-data-public.s3.amazonaws.com"
VOCAB_PREFIX = "data/rwe/omop-vocabs/"
synthea_prefix = dbutils.widgets.get("synthea_prefix").strip()
download_synthea = dbutils.widgets.get("download_synthea") == "true"
download_vocab = dbutils.widgets.get("download_vocab") == "true"

# COMMAND ----------

import os
import re
import shutil
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed


def list_objects(prefix: str):
    """List (key, size) for every object under a prefix of the public bucket (S3 ListObjectsV2 over HTTPS)."""
    objects, token = [], None
    while True:
        url = f"{BUCKET_URL}/?list-type=2&max-keys=1000&prefix={urllib.parse.quote(prefix)}"
        if token:
            url += f"&continuation-token={urllib.parse.quote(token)}"
        xml = urllib.request.urlopen(url, timeout=60).read().decode()
        objects += [(k, int(s)) for k, s in re.findall(r"<Key>([^<]+)</Key>.*?<Size>(\d+)</Size>", xml, re.S)]
        m = re.search(r"<NextContinuationToken>([^<]+)</NextContinuationToken>", xml)
        if not m:
            return objects
        token = m.group(1)


def download(key: str, size: int, dest: str) -> str:
    if os.path.exists(dest) and os.path.getsize(dest) == size:
        return "skipped"
    os.makedirs(os.path.dirname(dest), exist_ok=True)
    tmp = dest + ".part"
    with urllib.request.urlopen(f"{BUCKET_URL}/{urllib.parse.quote(key)}", timeout=300) as r, open(tmp, "wb") as f:
        shutil.copyfileobj(r, f, length=8 * 1024 * 1024)
    os.replace(tmp, dest)
    return "downloaded"


def sync(prefix: str, dest_root: str, keep) -> dict:
    jobs = [(k, s, os.path.join(dest_root, k[len(prefix):])) for k, s in list_objects(prefix) if keep(k)]
    total_mb = sum(s for _, s, _ in jobs) / 1e6
    print(f"{prefix}: {len(jobs)} files, {total_mb:,.0f} MB -> {dest_root}")
    results = {"downloaded": 0, "skipped": 0}
    with ThreadPoolExecutor(max_workers=8) as pool:
        futures = [pool.submit(download, k, s, d) for k, s, d in jobs]
        for fut in as_completed(futures):
            results[fut.result()] += 1
    print(f"  {results}")
    return results


# COMMAND ----------

# DBTITLE 1,Synthea CSV extracts (one folder per table)
if download_synthea:
    sync(synthea_prefix, synthea_landing_path, keep=lambda k: k.endswith(".csv.gz") or k.endswith(".csv"))
display(dbutils.fs.ls(synthea_landing_path))

# COMMAND ----------

# DBTITLE 1,OMOP vocabulary files
if download_vocab:
    sync(VOCAB_PREFIX, vocab_landing_path, keep=lambda k: k.endswith(".csv.gz"))
display(dbutils.fs.ls(vocab_landing_path))

# COMMAND ----------

# MAGIC %md
# MAGIC Copyright / License info of the notebook. Copyright Databricks, Inc. [2021].  The source in this notebook is provided subject to the [Databricks License](https://databricks.com/db-license-source). Synthea data: Apache License 2.0. OMOP vocabularies: see the licence terms of each vocabulary on [Athena](https://athena.ohdsi.org).
