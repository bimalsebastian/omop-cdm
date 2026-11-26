# Databricks notebook source
# MAGIC %md
# MAGIC # Generate a synthetic Japanese claims extract (CP932 / Shift-JIS)
# MAGIC Japanese real-world data vendors typically deliver claims (レセプト) extracts as Shift-JIS (CP932) encoded files with Japanese column headers, Japanese disease and drug names, ICD-10 codes in local formats and Japanese-era dates. This notebook generates a small **synthetic** extract with those characteristics, so the ingestion and mapping steps of a mapping factory can be exercised without real data.
# MAGIC
# MAGIC | File | Content | Irregularities included on purpose |
# MAGIC |---|---|---|
# MAGIC | `members.csv` | 加入者 (members): sex, birth year-month, enrolment period | full-width member ids (`Ｍ０００１２３４５`) |
# MAGIC | `receipts.csv` | レセプト (monthly claims): claim type 入院/外来/調剤 | |
# MAGIC | `diagnoses.csv` | 傷病: 標準病名 (Japanese disease name), ICD10コード, 疑いフラグ, 主傷病フラグ | ICD-10 without dots (`E119`), with dashes (`I50-`), full-width (`Ｅ１１９`); suspected diagnoses; a disease with no ICD-10 code; Japanese-era dates (`R050412`) |
# MAGIC | `drugs.csv` | 医薬品: 医薬品名, 一般名, ATCコード, 投与日数 | half-width katakana names (`ﾛｷｿﾌﾟﾛﾌｪﾝ`); Kampo (漢方) and Japan-only drugs without an ATC code |
# MAGIC
# MAGIC Disease names, ICD-10 codes and ATC codes are real classifications; member ids, claim ids, disease name codes and drug codes are **synthetic** (`SYN…`) and are not real YJ or receipt codes. All people are fictitious.

# COMMAND ----------

# MAGIC %run ./_config

# COMMAND ----------

dbutils.widgets.text("jp_members", "3000", "10 jp_members")
dbutils.widgets.text("jp_seed", "42", "11 jp_seed")
n_members = int(dbutils.widgets.get("jp_members"))
seed = int(dbutils.widgets.get("jp_seed"))
out_dir = f"{landing_path}/japan_claims"
dbutils.fs.mkdirs(out_dir)
ENCODING = "cp932"  # Shift-JIS (Windows code page 932)

# COMMAND ----------

import csv
import random
from datetime import date, timedelta

rng = random.Random(seed)

# (disease name code, 標準病名, ICD-10 as delivered, prevalence, related drugs)
DISEASES = [
    ("SYN8830001", "2型糖尿病", "E119", 0.14, ["SYN000000002", "SYN000000003"]),
    ("SYN8830002", "本態性高血圧症", "I10", 0.28, ["SYN000000001"]),
    ("SYN8830003", "脂質異常症", "E785", 0.22, ["SYN000000004", "SYN000000005"]),
    ("SYN8830004", "気管支喘息", "J459", 0.07, ["SYN000000006"]),
    ("SYN8830005", "逆流性食道炎", "K210", 0.10, ["SYN000000007", "SYN000000016"]),
    ("SYN8830006", "骨粗鬆症", "M819", 0.06, ["SYN000000008"]),
    ("SYN8830007", "うつ病", "F329", 0.05, ["SYN000000009"]),
    ("SYN8830008", "心房細動", "I48", 0.03, ["SYN000000010"]),
    ("SYN8830009", "心不全", "I50-", 0.03, []),
    ("SYN8830010", "乳癌", "C509", 0.015, ["SYN000000011"]),
    ("SYN8830011", "関節リウマチ", "M069", 0.02, ["SYN000000012"]),
    ("SYN8830012", "急性上気道炎", "J069", 0.30, ["SYN000000013", "SYN000000014", "SYN000000015"]),
    ("SYN8830013", "腰痛症", "M545", 0.12, ["SYN000000013"]),
    ("SYN8830014", "慢性腎臓病", "N189", 0.04, []),
    ("SYN8830015", "肺炎", "J189", 0.03, ["SYN000000015"]),
    ("SYN8830016", "肩こり", "", 0.08, ["SYN000000013"]),          # no ICD-10 code on the claim
]
# (drug code, 医薬品名, 一般名, ATC, typical days supplied)
DRUGS = {
    "SYN000000001": ("アムロジピン錠５ｍｇ", "アムロジピンベシル酸塩", "C08CA01", 30),
    "SYN000000002": ("メトホルミン塩酸塩錠２５０ｍｇ", "メトホルミン塩酸塩", "A10BA02", 30),
    "SYN000000003": ("シタグリプチン錠５０ｍｇ", "シタグリプチンリン酸塩水和物", "A10BH01", 30),
    "SYN000000004": ("アトルバスタチン錠１０ｍｇ", "アトルバスタチンカルシウム水和物", "C10AA05", 30),
    "SYN000000005": ("ロスバスタチン錠２．５ｍｇ", "ロスバスタチンカルシウム", "C10AA07", 30),
    "SYN000000006": ("モンテルカスト錠１０ｍｇ", "モンテルカストナトリウム", "R03DC03", 30),
    "SYN000000007": ("ランソプラゾールＯＤ錠１５ｍｇ", "ランソプラゾール", "A02BC03", 28),
    "SYN000000008": ("アレンドロン酸錠３５ｍｇ", "アレンドロン酸ナトリウム水和物", "M05BA04", 28),
    "SYN000000009": ("エスシタロプラム錠１０ｍｇ", "エスシタロプラムシュウ酸塩", "N06AB10", 30),
    "SYN000000010": ("アピキサバン錠５ｍｇ", "アピキサバン", "B01AF02", 30),
    "SYN000000011": ("タモキシフェン錠２０ｍｇ", "タモキシフェンクエン酸塩", "L02BA01", 30),
    "SYN000000012": ("プレドニゾロン錠５ｍｇ", "プレドニゾロン", "H02AB06", 14),
    "SYN000000013": ("ﾛｷｿﾌﾟﾛﾌｪﾝNa錠60mg", "ロキソプロフェンナトリウム水和物", "", 7),     # Japan-only NSAID, half-width katakana
    "SYN000000014": ("ツムラ葛根湯エキス顆粒（医療用）", "葛根湯", "", 7),                  # Kampo, no ATC
    "SYN000000015": ("カルボシステイン錠５００ｍｇ", "Ｌ－カルボシステイン", "R05CB03", 7),
    "SYN000000016": ("レバミピド錠１００ｍｇ", "レバミピド", "A02BX14", 14),
}

TO_FULL = str.maketrans("0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ", "０１２３４５６７８９ＡＢＣＤＥＦＧＨＩＪＫＬＭＮＯＰＱＲＳＴＵＶＷＸＹＺ")


def era_date(d: date) -> str:
    """Japanese era compact form: R (令和, 2019-05-01 onward) or H (平成)."""
    if d >= date(2019, 5, 1):
        return f"R{d.year - 2018:02d}{d.month:02d}{d.day:02d}"
    return f"H{d.year - 1988:02d}{d.month:02d}{d.day:02d}"


def fmt_date(d: date) -> str:
    return era_date(d) if rng.random() < 0.10 else d.strftime("%Y%m%d")


def month_iter(start: date, end: date):
    y, m = start.year, start.month
    while (y, m) <= (end.year, end.month):
        yield date(y, m, 1)
        y, m = (y + 1, 1) if m == 12 else (y, m + 1)


members, receipts, diagnoses, drugs = [], [], [], []
receipt_seq = 0
for i in range(1, n_members + 1):
    member_id = f"M{i:08d}"
    shown_id = member_id.translate(TO_FULL) if rng.random() < 0.05 else member_id
    sex = rng.choice(["1", "2"])
    birth = date(rng.randint(1940, 2015), rng.randint(1, 12), 1)
    enrol_start = date(rng.randint(2016, 2020), rng.randint(1, 12), 1)
    enrol_end = date(2024, 12, 1) if rng.random() < 0.8 else date(rng.randint(2021, 2024), rng.randint(1, 12), 1)
    members.append([shown_id, sex, birth.strftime("%Y%m"), enrol_start.strftime("%Y%m"), enrol_end.strftime("%Y%m"), rng.choice(["1", "2"])])

    age = 2024 - birth.year
    has = [d for d in DISEASES if rng.random() < d[3] * (1.6 if age >= 60 and d[2] not in ("J069",) else 0.6 if age < 30 else 1.0)]
    if not has:
        continue
    months = list(month_iter(enrol_start, enrol_end))
    for d in has:
        onset_idx = rng.randrange(len(months))
        chronic = d[2] not in ("J069", "J189", "M545")
        visit_months = months[onset_idx: onset_idx + (rng.randint(3, 12) if chronic else 1)]
        for k, ym in enumerate(visit_months):
            receipt_seq += 1
            rid = f"R{receipt_seq:09d}"
            claim_type = "入院" if (d[2] in ("J189", "I50-") and rng.random() < 0.3) else "外来"
            days = rng.randint(3, 14) if claim_type == "入院" else rng.randint(1, 3)
            receipts.append([rid, shown_id, ym.strftime("%Y%m"), claim_type, f"F{rng.randint(1, 120):05d}", str(days)])
            icd = d[2]
            if icd and rng.random() < 0.05:
                icd = icd.translate(TO_FULL)
            start = ym + timedelta(days=rng.randint(0, 27))
            suspected = "1" if (k == 0 and rng.random() < 0.08) else "0"
            diagnoses.append([rid, shown_id, d[0], d[1], icd, suspected, "1" if k == 0 else rng.choice(["0", "1"]), fmt_date(start)])
            for code in d[4]:
                if rng.random() < 0.85:
                    name, generic, atc, supply = DRUGS[code]
                    drugs.append([rid, shown_id, fmt_date(start + timedelta(days=rng.randint(0, 2))), code, name, generic, atc,
                                  str(supply if rng.random() < 0.9 else 200), str(supply * rng.choice([1, 2, 3]))])


def write(fname, header, rows):
    path = f"{out_dir}/{fname}"
    with open(path, "w", encoding=ENCODING, newline="") as fh:
        w = csv.writer(fh)
        w.writerow(header)
        w.writerows(rows)
    print(f"{fname:15s} {len(rows):>8,} rows  ({ENCODING})")


write("members.csv", ["加入者ID", "性別", "生年月", "加入開始年月", "加入終了年月", "本人家族区分"], members)
write("receipts.csv", ["レセプトID", "加入者ID", "診療年月", "請求区分", "医療機関ID", "診療実日数"], receipts)
write("diagnoses.csv", ["レセプトID", "加入者ID", "傷病名コード", "標準病名", "ICD10コード", "疑いフラグ", "主傷病フラグ", "診療開始日"], diagnoses)
write("drugs.csv", ["レセプトID", "加入者ID", "調剤年月日", "医薬品コード", "医薬品名", "一般名", "ATCコード", "投与日数", "数量"], drugs)

# COMMAND ----------

# DBTITLE 1,proof that the files are Shift-JIS, not UTF-8
with open(f"{out_dir}/diagnoses.csv", "rb") as fh:
    raw = fh.read(200)
print(raw[:120])
try:
    raw.decode("utf-8")
    print("decodes as UTF-8")
except UnicodeDecodeError as e:
    print(f"not UTF-8 ({e.reason}); decodes as cp932: {raw.decode('cp932', errors='replace')[:80]}")

# COMMAND ----------

# MAGIC %md
# MAGIC Copyright / License info of the notebook. Copyright Databricks, Inc. [2026].  The source in this notebook is provided subject to the [Databricks License](https://databricks.com/db-license-source). Synthetic data: no real persons, claims or proprietary codes.
