# Databricks notebook source
# MAGIC %md
# MAGIC # Mapping review loop, step 1: propose candidate standard concepts for unmapped source codes
# MAGIC Reads the worklist (`meta_schema.unmapped_source_codes`, written by `20-omop54-load`) and proposes up to `candidates_per_code` standard concepts for each open code. Reviewers then accept, change or reject them in the **mapping review app** (`apps/mapping_review`), and `31-mapping-release` publishes the approved mappings as a versioned release that the next load uses.
# MAGIC
# MAGIC | Method | How | Score |
# MAGIC |---|---|---|
# MAGIC | `lexical_exact` | the source description equals a standard concept name or synonym (case-insensitive) | 1.0 |
# MAGIC | `lexical_tokens` | word overlap (Jaccard) between the source description and standard concept names and synonyms, ignoring numbers, units, dose forms and salts; weak overlaps (score below 0.4) are dropped | 0.9 x overlap |
# MAGIC | `llm_grounded_exact` / `llm_grounded_tokens` | an LLM translates and normalises the source description (for example Japanese disease and drug names) and suggests standard terms; **each term is looked up in the vocabulary**, so only real, valid, standard concepts are proposed | 0.9 / 0.81 x overlap (0.85 / 0.77 for the English name) |
# MAGIC
# MAGIC The LLM never supplies concept ids: it supplies words, and the vocabulary supplies the ids. Candidates in a different domain from the one the source record expects are down-weighted (x0.8).
# MAGIC
# MAGIC **Pluggable model.** `llm_endpoint` is any chat model serving endpoint in the workspace: a Databricks-hosted foundation model, or an *external model* endpoint that routes to an approved gateway (for example an enterprise API gateway in front of a licensed model). Leave it empty to run lexical matching only.

# COMMAND ----------

# MAGIC %run ./_config

# COMMAND ----------

import json
import re
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

from pyspark.sql import Window as W
from pyspark.sql import functions as F

dbutils.widgets.text("llm_endpoint", "databricks-claude-sonnet-5-5", "20 llm_endpoint")
dbutils.widgets.text("max_codes", "300", "21 max_codes")
dbutils.widgets.text("candidates_per_code", "5", "22 candidates_per_code")
llm_endpoint = dbutils.widgets.get("llm_endpoint").strip()
max_codes = int(dbutils.widgets.get("max_codes"))
k = int(dbutils.widgets.get("candidates_per_code"))
run_id = f"cand-{datetime.now(timezone.utc):%Y%m%dT%H%M%S}-{uuid.uuid4().hex[:6]}"
run_ts = datetime.now(timezone.utc)
META = lambda t: fq(catalog, meta_schema, t)
CDM = lambda t: fq(catalog, cdm_schema, t)

spark.sql(f"""CREATE TABLE IF NOT EXISTS {META('mapping_decisions')} (
  decision_id STRING NOT NULL, source_table STRING, source_vocabulary_id STRING NOT NULL, source_code STRING NOT NULL,
  source_description STRING, decision STRING NOT NULL, target_concept_id BIGINT, target_concept_name STRING,
  target_vocabulary_id STRING, candidate_method STRING, candidate_score DOUBLE, comment STRING,
  proposed_by STRING NOT NULL, proposed_at TIMESTAMP NOT NULL, status STRING NOT NULL,
  reviewed_by STRING, reviewed_at TIMESTAMP, review_comment STRING, released_in STRING)
COMMENT 'Mapping review decisions. A reviewer proposes a mapping (decision map, or no_map when no standard concept fits); a second, different reviewer approves or rejects it (separation of duties). Approved decisions are published by 31-mapping-release. Written by the mapping review app.'""")

open_codes = (spark.table(META("unmapped_source_codes")).where("review_status = 'open'")
              .join(spark.table(META("mapping_decisions")).where("status IN ('proposed', 'approved')")
                    .select("source_vocabulary_id", "source_code").distinct(), ["source_vocabulary_id", "source_code"], "left_anti")
              .orderBy(F.desc("n_records")).limit(max_codes))
codes = open_codes.collect()
print(f"{len(codes)} open source codes to propose candidates for (run {run_id})")

# COMMAND ----------

# DBTITLE 1,optional: ask the model for English names and standard terms
STOP = {"the", "and", "for", "with", "without", "unspecified", "other", "due", "not", "nos", "type", "of", "in", "on", "by", "to",
        # dose forms, salts, units and packaging carry no meaning for matching a concept
        "tablet", "tablets", "oral", "capsule", "capsules", "granules", "extract", "injection", "solution", "suspension",
        "cream", "ointment", "patch", "powder", "syrup", "drops", "medical", "use", "sodium", "potassium", "calcium",
        "hydrochloride", "hydrate", "hydrated", "sulfate", "acetate", "maleate", "mesylate", "besylate", "tartrate",
        "mg", "mcg", "ml", "unit", "units", "dose", "product", "pack"}
MIN_TOKEN_SCORE = 0.4
PROMPT = """You help map source codes from healthcare data to OMOP standard concepts.
For each item, return:
- "english": the item's name in English, normalised (expand abbreviations; translate if it is not English);
- "terms": up to 3 names of the standard concept it most likely maps to, written as they appear in the standard vocabulary: SNOMED CT preferred terms for conditions, procedures and observations; RxNorm ingredient names (lower case, e.g. "loxoprofen") for drugs; LOINC names for measurements;
- "domain": one of Condition, Drug, Procedure, Measurement, Observation, Device;
- "rationale": one short sentence.
Do not invent codes or concept ids. Reply with a JSON array only, one object per item, in the same order, each with an "id" copied from the input.
Items:
"""


def ask_model(batch):
    from databricks.sdk import WorkspaceClient
    from databricks.sdk.service.serving import ChatMessage, ChatMessageRole
    items = [{"id": i, "code": r["source_code"], "vocabulary": r["source_vocabulary_id"],
              "description": r["source_description"], "expected_domain": r["expected_domain"]} for i, r in batch]
    resp = WorkspaceClient().serving_endpoints.query(
        name=llm_endpoint, max_tokens=4000,   # no temperature: some hosted models reject it
        messages=[ChatMessage(role=ChatMessageRole.USER, content=PROMPT + json.dumps(items, ensure_ascii=False))])
    text = resp.choices[0].message.content
    text = text if isinstance(text, str) else "".join(getattr(p, "text", "") for p in text)
    m = re.search(r"\[.*\]", text, re.S)
    out = json.loads(m.group(0)) if m else []
    return [o for o in out if isinstance(o, dict) and "id" in o]


def ask_model_safe(batch):
    try:
        return ask_model(batch)
    except Exception as e:  # one failed batch should not stop the others
        print(f"model call failed for {len(batch)} codes: {str(e)[:200]}")
        return []


llm = {}
if llm_endpoint and codes:
    batches = [list(enumerate(codes))[i:i + 20] for i in range(0, len(codes), 20)]
    with ThreadPoolExecutor(max_workers=4) as pool:
        for res in pool.map(ask_model_safe, batches):
            for o in res:
                llm[int(o["id"])] = o
    print(f"Model {llm_endpoint}: answers for {len(llm)} of {len(codes)} codes")
    if codes and not llm:
        print(f"WARNING: no answers from {llm_endpoint}; candidates are lexical only. Check the endpoint name and permissions.")
else:
    print("No llm_endpoint: lexical candidates only")

# COMMAND ----------

# DBTITLE 1,ground every query string in the vocabulary
queries = []   # (idx, query_text, method_prefix, weight)
for i, r in enumerate(codes):
    if r["source_description"]:
        queries.append((i, r["source_description"], "lexical", 1.0, None))
    for t in (llm.get(i, {}).get("terms") or [])[:3]:
        if isinstance(t, str) and t.strip():
            queries.append((i, t.strip(), "llm_grounded", 0.9, llm[i].get("domain")))
    eng = llm.get(i, {}).get("english")
    if isinstance(eng, str) and eng.strip():
        queries.append((i, eng.strip(), "llm_grounded", 0.85, llm[i].get("domain")))
if not queries:
    dbutils.notebook.exit("nothing to propose")

q = spark.createDataFrame(queries, "idx int, query string, method string, weight double, llm_domain string")
norm = lambda c: F.trim(F.regexp_replace(F.lower(c), r"[^a-z0-9]+", " "))
tokens = lambda c: F.array_distinct(F.filter(F.split(norm(c), " "), lambda t: (F.length(t) >= 3) & ~t.isin(*STOP) & ~t.rlike("^[0-9]+[a-z]{0,3}$")))   # 100, 60mg, 5ml

valid = "standard_concept = 'S' AND (invalid_reason IS NULL OR invalid_reason = '') AND domain_id IN ('Condition','Drug','Procedure','Measurement','Observation','Device')"
std = spark.table(CDM("concept")).where(valid).select("concept_id", "concept_name", "domain_id", "vocabulary_id", "concept_class_id")
names = (std.select("concept_id", F.col("concept_name").alias("name"))
         .unionByName(spark.table(CDM("concept_synonym")).join(std.select("concept_id"), "concept_id")
                      .select("concept_id", F.col("concept_synonym_name").alias("name")))
         .where("name IS NOT NULL").withColumn("norm", norm(F.col("name")))
         .where(F.length("norm") >= 3))            # names that are only symbols (for example '%') never match

# exact (normalised) name or synonym
exact = (q.withColumn("norm", norm(F.col("query"))).where(F.length("norm") >= 3).join(names, "norm")
         .select("idx", "query", F.concat(F.col("method"), F.lit("_exact")).alias("method"), "llm_domain", "concept_id",
                 F.col("weight").alias("score")))
# word overlap: inverted index on concept names restricted to words that occur in the queries
qt = q.withColumn("qtok", tokens(F.col("query"))).where(F.size("qtok") > 0)
qwords = qt.select(F.explode("qtok").alias("tok")).distinct()
ct = names.withColumn("ctok", tokens(F.col("name"))).where(F.size("ctok").between(1, 12))
hits = (ct.select("concept_id", "name", "ctok", F.explode("ctok").alias("tok")).join(F.broadcast(qwords), "tok")
        .select("concept_id", "name", "ctok").distinct())
pairs = (qt.select("idx", "query", "method", "weight", "llm_domain", "qtok", F.explode("qtok").alias("tok"))
         .join(hits.select("concept_id", "name", "ctok", F.explode("ctok").alias("tok")), "tok")
         .select("idx", "query", "method", "weight", "llm_domain", "qtok", "concept_id", "ctok").distinct())
overlap = (pairs.withColumn("shared", F.size(F.array_intersect("qtok", "ctok")))
           .withColumn("jaccard", F.col("shared") / (F.size("qtok") + F.size("ctok") - F.col("shared")))
           .where("jaccard >= 0.34")
           .select("idx", "query", F.concat(F.col("method"), F.lit("_tokens")).alias("method"), "llm_domain", "concept_id",
                   (F.col("weight") * 0.9 * F.col("jaccard")).alias("score")))

meta_rows = spark.createDataFrame(
    [(i, r["source_table"], r["source_vocabulary_id"], r["source_code"], r["source_description"], int(r["n_records"]), r["expected_domain"],
      (llm.get(i) or {}).get("english"), (llm.get(i) or {}).get("rationale")) for i, r in enumerate(codes)],
    "idx int, source_table string, source_vocabulary_id string, source_code string, source_description string, n_records long, "
    "expected_domain string, llm_english string, llm_rationale string")
cands = (exact.unionByName(overlap).join(std, "concept_id").join(meta_rows, "idx")
         .withColumn("score", F.round(F.col("score") * F.when(F.col("domain_id") == F.col("expected_domain"), 1.0).otherwise(0.8), 4))
         .where(F.col("method").endswith("_exact") | (F.col("score") >= MIN_TOKEN_SCORE)))
best = cands.withColumn("rn", F.row_number().over(W.partitionBy("idx", "concept_id").orderBy(F.desc("score"), "method"))).where("rn = 1").drop("rn")
ranked = (best.withColumn("rank", F.row_number().over(W.partitionBy("idx").orderBy(F.desc("score"), "concept_name", "concept_id")))
          .where(F.col("rank") <= k)
          .select(F.lit(run_id).alias("candidate_run_id"), F.lit(run_ts).alias("generated_at"), "source_table", "source_vocabulary_id",
                  "source_code", "source_description", "n_records", "expected_domain", "rank",
                  F.col("concept_id").alias("target_concept_id"), F.col("concept_name").alias("target_concept_name"),
                  F.col("domain_id").alias("target_domain_id"), F.col("vocabulary_id").alias("target_vocabulary_id"),
                  F.col("concept_class_id").alias("target_concept_class_id"), "method", F.col("query").alias("matched_text"), "score",
                  "llm_english", "llm_rationale", F.lit(llm_endpoint or None).cast("string").alias("model")))

# COMMAND ----------

# DBTITLE 1,write candidates (replacing earlier candidates for the same codes)
cand_table = META("mapping_candidates")
if spark.catalog.tableExists(f"{catalog}.{meta_schema}.mapping_candidates"):
    meta_rows.select("source_vocabulary_id", "source_code").createOrReplaceTempView("__proposed_codes")
    spark.sql(f"""MERGE INTO {cand_table} t USING __proposed_codes s
                  ON t.source_vocabulary_id = s.source_vocabulary_id AND t.source_code = s.source_code
                  WHEN MATCHED THEN DELETE""")
ranked.write.mode("append").option("mergeSchema", "true").saveAsTable(cand_table)
spark.sql(f"COMMENT ON TABLE {cand_table} IS 'Candidate standard concepts for unmapped source codes, ranked per code: lexical matches and LLM-suggested terms grounded in the vocabulary (the model never supplies concept ids). Written by 30-mapping-candidates; reviewed in the mapping review app.'")

summary = spark.table(cand_table).where(F.col("candidate_run_id") == run_id)
print(f"codes with at least one candidate: {summary.select('source_vocabulary_id', 'source_code').distinct().count()} of {len(codes)}")
display(summary.where("rank = 1").orderBy(F.desc("n_records")).select("source_vocabulary_id", "source_code", "source_description", "llm_english",
        "target_concept_id", "target_concept_name", "target_domain_id", "method", "score").limit(50))

# COMMAND ----------

# MAGIC %md
# MAGIC Copyright / License info of the notebook. Copyright Databricks, Inc. [2026].  The source in this notebook is provided subject to the [Databricks License](https://databricks.com/db-license-source).
