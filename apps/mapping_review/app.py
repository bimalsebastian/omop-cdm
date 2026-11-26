"""Mapping review app: propose and approve source-to-standard concept mappings (OMOP CDM v5.4)."""
import os
import uuid
from datetime import datetime, timezone

import pandas as pd
import streamlit as st
from databricks import sql
from databricks.sdk.core import Config

st.set_page_config(page_title="OMOP mapping review", layout="wide")
cfg = Config()
CATALOG = os.environ.get("OMOP_CATALOG", "main")
SOURCES = [tuple(x.split("|")) for x in os.environ.get("OMOP_SOURCES", "Synthea|omop54_meta|omop54").split(";") if x.count("|") == 2]


def q(name: str) -> str:
    return "`" + name.replace("`", "``") + "`"


@st.cache_resource
def connection():
    return sql.connect(server_hostname=cfg.host, http_path=f"/sql/1.0/warehouses/{os.environ['DATABRICKS_WAREHOUSE_ID']}",
                       credentials_provider=lambda: cfg.authenticate)


def run(statement: str, params: dict | None = None) -> pd.DataFrame:
    with connection().cursor() as cur:
        cur.execute(statement, params or {})
        if cur.description is None:
            return pd.DataFrame()
        return cur.fetchall_arrow().to_pandas()


# The reviewer is whoever the Databricks Apps proxy authenticated; the app never accepts an identity from anywhere else.
user = st.context.headers.get("X-Forwarded-Email") or st.context.headers.get("X-Forwarded-Preferred-Username")
if not user:
    st.error("No signed-in user. Open the app through its Databricks Apps URL.")
    st.stop()
st.sidebar.title("OMOP mapping review")
label = st.sidebar.selectbox("Source CDM", [s[0] for s in SOURCES])
_, META, CDM = next(s for s in SOURCES if s[0] == label)
M = lambda t: f"{q(CATALOG)}.{q(META)}.{q(t)}"
C = lambda t: f"{q(CATALOG)}.{q(CDM)}.{q(t)}"
st.sidebar.caption(f"Signed in as **{user}**\n\n{CATALOG}.{META} / {CATALOG}.{CDM}")

tab_queue, tab_approve, tab_history = st.tabs(["Review queue", "Approve", "Releases and history"])

# ---------------------------------------------------------------- review queue
with tab_queue:
    queue = run(f"""
        SELECT w.source_table, w.source_vocabulary_id, w.source_code, w.source_description, w.expected_domain,
               w.n_records, w.n_persons, w.small_cell_suppressed
        FROM {M('unmapped_source_codes')} w
        LEFT ANTI JOIN (SELECT source_vocabulary_id, source_code FROM {M('mapping_decisions')}
                        WHERE status IN ('proposed', 'approved')) d
          ON d.source_vocabulary_id = w.source_vocabulary_id AND d.source_code <=> w.source_code
        WHERE w.review_status = 'open'
        ORDER BY w.n_records DESC LIMIT 500""")
    c1, c2, c3 = st.columns(3)
    c1.metric("Open codes", len(queue))
    c2.metric("Records affected", int(queue["n_records"].sum()) if len(queue) else 0)
    if len(queue) == 0:
        st.success("No open codes. Everything in the worklist has a proposal or decision.")
    else:
        queue["label"] = queue.apply(lambda r: f"{r.source_vocabulary_id} {r.source_code} | {r.source_description} ({r.n_records:,} records)", axis=1)
        pick = st.selectbox("Source code", queue["label"].tolist())
        row = queue[queue["label"] == pick].iloc[0]
        st.markdown(f"**{row.source_description}**  \n`{row.source_vocabulary_id}` `{row.source_code}` from `{row.source_table}`, "
                    f"expected domain **{row.expected_domain}**, {row.n_records:,} records, "
                    f"{'fewer than 11 persons' if row.small_cell_suppressed else f'{int(row.n_persons):,} persons'}")
        cands = run(f"""SELECT rank, target_concept_id, target_concept_name, target_domain_id, target_vocabulary_id,
                               target_concept_class_id, method, matched_text, round(score, 3) AS score, llm_english, llm_rationale
                        FROM {M('mapping_candidates')}
                        WHERE source_vocabulary_id = :voc AND source_code = :code ORDER BY rank""",
                    {"voc": row.source_vocabulary_id, "code": row.source_code})
        if len(cands) and cands["llm_english"].notna().any():
            st.info(f"Model reading: **{cands['llm_english'].dropna().iloc[0]}**. {cands['llm_rationale'].dropna().iloc[0] if cands['llm_rationale'].notna().any() else ''}")
        st.dataframe(cands.drop(columns=["llm_english", "llm_rationale"]), hide_index=True, use_container_width=True)
        options = [f"{r.target_concept_id} | {r.target_concept_name} ({r.target_domain_id}, {r.target_vocabulary_id})" for r in cands.itertuples()]
        choice = st.radio("Decision", options + ["Another concept id", "No suitable standard concept"], index=0)
        other_id = st.number_input("Concept id", min_value=0, step=1, value=0) if choice == "Another concept id" else None
        comment = st.text_input("Comment (why this concept)")
        if st.button("Propose", type="primary"):
            if choice == "No suitable standard concept":
                decision, cid, cname, cvoc, method, score = "no_map", 0, None, None, "manual", None
            else:
                if choice == "Another concept id":
                    chk = run(f"""SELECT concept_id, concept_name, vocabulary_id, domain_id FROM {C('concept')}
                                  WHERE concept_id = :cid AND standard_concept = 'S' AND (invalid_reason IS NULL OR invalid_reason = '')""",
                              {"cid": int(other_id)})
                    if chk.empty:
                        st.error(f"{other_id} is not a valid standard concept in {CDM}.concept")
                        st.stop()
                    cid, cname, cvoc, method, score = int(chk.concept_id[0]), chk.concept_name[0], chk.vocabulary_id[0], "manual", None
                else:
                    r = cands.iloc[options.index(choice)]
                    cid, cname, cvoc, method, score = int(r.target_concept_id), r.target_concept_name, r.target_vocabulary_id, r.method, float(r.score)
                decision = "map"
            run(f"""INSERT INTO {M('mapping_decisions')}
                    (decision_id, source_table, source_vocabulary_id, source_code, source_description, decision, target_concept_id,
                     target_concept_name, target_vocabulary_id, candidate_method, candidate_score, comment, proposed_by, proposed_at, status)
                    VALUES (:id, :tbl, :voc, :code, :descr, :decision, :cid, :cname, :cvoc, :method, :score, :comment, :user, current_timestamp(), 'proposed')""",
                {"id": str(uuid.uuid4()), "tbl": row.source_table, "voc": row.source_vocabulary_id, "code": row.source_code,
                 "descr": row.source_description, "decision": decision, "cid": cid, "cname": cname, "cvoc": cvoc, "method": method,
                 "score": score, "comment": comment or None, "user": user})
            st.success("Proposed. A second reviewer approves it in the Approve tab.")
            st.rerun()

# ---------------------------------------------------------------- approve
with tab_approve:
    props = run(f"""SELECT decision_id, source_vocabulary_id, source_code, source_description, decision, target_concept_id,
                           target_concept_name, target_vocabulary_id, candidate_method, candidate_score, comment, proposed_by, proposed_at
                    FROM {M('mapping_decisions')} WHERE status = 'proposed' ORDER BY proposed_at""")
    mine = props[props["proposed_by"] == user]
    others = props[props["proposed_by"] != user]
    st.metric("Proposals waiting for you", len(others))
    if len(mine):
        st.caption(f"{len(mine)} of your own proposals are waiting for another reviewer (you cannot approve your own).")
    for r in others.itertuples():
        with st.expander(f"{r.source_vocabulary_id} {r.source_code} | {r.source_description}  →  "
                         f"{'no standard concept' if r.decision == 'no_map' else f'{r.target_concept_id} {r.target_concept_name}'}"):
            st.write(f"Proposed by {r.proposed_by} at {r.proposed_at} ({r.candidate_method}, score {r.candidate_score}). {r.comment or ''}")
            note = st.text_input("Review comment", key=f"c_{r.decision_id}")
            a, b = st.columns(2)
            for col, status, text in ((a, "approved", "Approve"), (b, "rejected", "Reject")):
                if col.button(text, key=f"{status}_{r.decision_id}"):
                    run(f"""UPDATE {M('mapping_decisions')} SET status = :status, reviewed_by = :user, reviewed_at = current_timestamp(),
                                   review_comment = :note
                            WHERE decision_id = :id AND status = 'proposed' AND proposed_by <> :user""",
                        {"status": status, "user": user, "note": note or None, "id": r.decision_id})
                    st.rerun()

# ---------------------------------------------------------------- history
with tab_history:
    try:
        st.subheader("Releases")
        st.dataframe(run(f"SELECT * FROM {M('mapping_releases')} ORDER BY release_id DESC"), hide_index=True, use_container_width=True)
    except Exception:
        st.caption("No releases yet: run 31-mapping-release after approving decisions.")
    st.subheader("Decisions")
    st.dataframe(run(f"""SELECT status, decision, source_vocabulary_id, source_code, source_description, target_concept_id, target_concept_name,
                                proposed_by, proposed_at, reviewed_by, reviewed_at, released_in
                         FROM {M('mapping_decisions')} ORDER BY proposed_at DESC LIMIT 500"""), hide_index=True, use_container_width=True)
