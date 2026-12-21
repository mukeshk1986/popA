# Databricks notebook source
# MAGIC %md
# MAGIC # Data Reconciliation: Ingestion → Transformation → Curation
# MAGIC Read-only. Checks that every record that should move between layers did, for one plan and one load month.
# MAGIC
# MAGIC The load de-duplicates, filters and (for enrollment) splits rows by year, so raw counts are not always
# MAGIC equal. Each check therefore works out the **expected** rows from the source and compares them to the
# MAGIC target **by key**, so a missing row cannot be hidden by an extra one.
# MAGIC
# MAGIC `source_rows` → (`source_to_expected` explains the difference) → `expected_rows` ↔ `target_rows`
# MAGIC
# MAGIC | Status | Meaning |
# MAGIC |---|---|
# MAGIC | PASS | Reconciled |
# MAGIC | WARN | Needs a look, but can be legitimate; see `reason` |
# MAGIC | FAIL | Missing, extra or duplicate records |
# MAGIC | NO_DATA | Nothing to compare for the month |
# MAGIC | TABLE_MISSING / ERROR | The check could not run |
# MAGIC
# MAGIC | `rule_basis` | Meaning |
# MAGIC |---|---|
# MAGIC | code | Taken from the load code in this repo |
# MAGIC | inferred | Load code is missing or unreadable in this repo; keys come from the DDL and `merge_keys` config. Confirm before relying on it |

# COMMAND ----------

# DBTITLE 1,Parameters
from datetime import datetime

current_year = datetime.now().year

dbutils.widgets.dropdown("env", "DEV", ["DEV", "QA", "STG", "PROD"], "Environment")
dbutils.widgets.text("plan_name", "non_anthem", "Plan Name")
dbutils.widgets.dropdown("source_load_month", "01", [f"{i:02d}" for i in range(1, 13)], "Source Load Month")
dbutils.widgets.dropdown(
    "source_load_year", str(current_year),
    [str(y) for y in range(current_year - 3, current_year + 1)], "Source Load Year"
)
dbutils.widgets.dropdown("layer", "ALL", ["ALL", "INGESTION", "TRANSFORMATION", "CURATION"], "Layer")
# Samples print member and claim IDs into the notebook output, so they are off by default
dbutils.widgets.text("sample_rows", "0", "Sample keys per failed check (contains PHI)")
dbutils.widgets.dropdown("fail_on_mismatch", "N", ["N", "Y"], "Fail the job on FAIL/ERROR")

env = dbutils.widgets.get("env").strip().lower()
plan_name = dbutils.widgets.get("plan_name").strip().lower()
year_month = f"{dbutils.widgets.get('source_load_year')}_{dbutils.widgets.get('source_load_month')}"
layer = dbutils.widgets.get("layer")
sample_rows = int(dbutils.widgets.get("sample_rows") or 0)
fail_on_mismatch = dbutils.widgets.get("fail_on_mismatch") == "Y"

if not plan_name:
    raise ValueError("plan_name is required (use non_anthem for the unprefixed schemas)")

catalog = f"pop_{env}"
# Same rule as get_plan_name() in src/spark/helpers/databricks_util.py
schema_prefix = "" if plan_name == "non_anthem" else f"{plan_name}_"

print(f"Catalog: {catalog} | Schema prefix: '{schema_prefix}' | Month: {year_month} | Layer: {layer}")

# COMMAND ----------

# DBTITLE 1,Helpers
from concurrent.futures import ThreadPoolExecutor


def fq(table):
    """'ingestion.stage_member' -> 'pop_dev.<plan>_ingestion.stage_member'"""
    return f"{catalog}.{schema_prefix}{table}"


def month_filter(column="SOURCE_LOAD_MONTH"):
    # The supplemental loader can stamp YYYY-MM instead of YYYY_MM, so accept both
    return f"{column} IN ('{year_month}', '{year_month.replace('_', '-')}')"


def parse_date(expr):
    """Same three formats the load SQL accepts; anything else is NULL."""
    s = f"TRIM(CAST({expr} AS STRING))"
    return f"""CAST(CASE
        WHEN {s} RLIKE '^[0-9]{{8}}$' THEN try_to_timestamp({s}, 'yyyyMMdd')
        WHEN {s} RLIKE '^[0-9]{{4}}-[0-9]{{2}}-[0-9]{{2}}$' THEN try_to_timestamp({s}, 'yyyy-MM-dd')
        WHEN {s} RLIKE '^[0-9]{{1,2}}/[0-9]{{1,2}}/[0-9]{{4}}$' THEN try_to_timestamp({s}, 'M/d/yyyy')
    END AS DATE)"""


def norm(expr, dtype="str"):
    """Makes a string stage value and a typed target value comparable. NULL and blank are equal."""
    if dtype == "date":
        return f"COALESCE(CAST({parse_date(expr)} AS STRING), '')"
    if dtype == "num":
        return f"COALESCE(CAST(try_cast(TRIM(CAST({expr} AS STRING)) AS DECIMAL(22,2)) AS STRING), '')"
    return f"COALESCE(TRIM(CAST({expr} AS STRING)), '')"


def key_select(keys, side):
    """side 0 = source expression, side 1 = target column"""
    return ", ".join(f"{norm(k[side], k[2])} AS k{i}" for i, k in enumerate(keys))


def K(*specs):
    """'COL', 'COL:type' or 'SRC=TGT:type' -> (source, target, type)"""
    keys = []
    for spec in specs:
        names, _, dtype = spec.partition(":")
        src, _, tgt = names.partition("=")
        keys.append((src, tgt or src, dtype or "str"))
    return keys


def count(sql):
    return spark.sql(f"SELECT COUNT(*) FROM ({sql})").collect()[0][0]


def missing_tables(tables):
    return [fq(t) for t in tables if not spark.catalog.tableExists(fq(t))]


def run_parallel(fn, items):
    # The checks are independent, and most of the time is spent waiting on Spark
    with ThreadPoolExecutor(max_workers=4) as pool:
        return list(pool.map(fn, items))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Ingestion tables
# MAGIC Is each stage table present and loaded, and are its keys usable? Rows with no `SOURCE_LOAD_MONTH` fail,
# MAGIC because every later step filters on it and would silently skip them.

# COMMAND ----------

# DBTITLE 1,Ingestion checks
STAGE_KEYS = {
    "stage_member": K("HOME_PLAN_ID_CD", "MEMB_ID_CD"),
    "stage_member_enrollment": K("HOME_PLAN_ID_CD", "MEMB_ID_CD", "COVRG_BEGIN_DT:date", "PROD_ID_CD",
                                 "PROD_TYPE_CD", "SUB_ID"),
    "stage_member_enrollment_history": K("HOME_PLAN_ID_CD", "MEMB_ID_CD", "BHI_MEMB_ID", "CONTRACT_BEGIN_DT:date"),
    "stage_facility_header": K("HOME_PLAN_ID_CD", "CLM_ID_CD"),
    "stage_facility_detail": K("HOME_PLAN_ID_CD", "CLM_ID_CD", "CLM_LN_NUM:num"),
    "stage_facility_diag": K("HOME_PLAN_ID_CD", "CLM_ID_CD", "DIAG_TYPE_CD", "DIAG_NUM", "DIAG_CD"),
    "stage_professional": K("HOME_PLAN_ID_CD", "CLM_ID_CD", "CLM_LN_NUM:num"),
    "stage_professional_diag": K("HOME_PLAN_ID_CD", "CLM_ID_CD", "DIAG_TYPE_CD", "DIAG_NUM", "DIAG_CD"),
    "stage_pharmacy": K("HOME_PLAN_ID_CD", "CLM_ID_CD", "CLM_LN_NUM:num"),
    "stage_provider": K("HOME_PLAN_ID_CD", "PROVIDER_ID"),
    "stage_location": K("HOME_PLAN_ID_CD", "BILL_PROV_ID", "LOCATION_ID", "LOCATION_ADDRESS_ID:num"),
    "stage_designated_provider": K("HOME_PLAN_ID_CD", "MEMB_ID_CD", "PROV_ID", "START_DATE:date"),
    "stage_lab": K("HOME_PLAN_ID_CD", "CLM_ID_CD", "MEMB_ID_CD", "LOINC_CD", "SERV_DT:date",
                   "LAB_RESULT_CD", "LAB_RESULT_VAL"),
    "stage_quality_events": K("HOME_PLAN_ID_CD", "MEMB_ID_CD", "EVENT_CD", "EVENT_DT:date", "CLM_ID_CD",
                              "CLM_LN_NUM:num"),
    "stage_health_events": K("HOME_PLAN_ID_CD", "MEMB_ID_CD", "COND_CAT", "COND_VER", "RECORD_ID", "RECORD_SUB_ID"),
    "stage_medicare_mao": K("CONTRACT_ID", "MBI", "ICN"),
    # Row counts only: no unique key is defined for these
    "stage_mmr": [],
    "stage_medicare_mao_header": [],
    "stage_medicare_mao_trailer": [],
    "stage_medicare_mor_partc_header": [],
    "stage_medicare_mor_partc_trailer": [],
}

INGESTION_SCHEMA = ("table STRING, total_rows BIGINT, month_rows BIGINT, rows_without_month BIGINT, "
                    "rows_with_blank_id BIGINT, duplicate_rows BIGINT, status STRING, reason STRING")


def check_stage(table):
    name = f"ingestion.{table}"
    try:
        if missing_tables([name]):
            return (table, None, None, None, None, None, "TABLE_MISSING", f"{fq(name)} not found")

        keys = STAGE_KEYS[table]
        # The first two keys identify the member, claim or provider; later ones may legitimately be blank
        blank = " OR ".join(f"{norm(k[0], k[2])} = ''" for k in keys[:2]) or "FALSE"
        total, in_month, no_month, blank_ids = spark.sql(f"""
            SELECT COUNT(*), COUNT_IF({month_filter()}),
                   COUNT_IF(COALESCE(TRIM(SOURCE_LOAD_MONTH), '') = ''),
                   COUNT_IF({month_filter()} AND ({blank}))
            FROM {fq(name)}
        """).collect()[0]
        dups = None
        if keys:
            dups = in_month - count(
                f"SELECT DISTINCT {key_select(keys, 0)} FROM {fq(name)} WHERE {month_filter()}")

        fails, warns = [], []
        if no_month:
            fails.append(f"{no_month} rows have no SOURCE_LOAD_MONTH and will never be transformed")
        if blank_ids:
            fails.append(f"{blank_ids} rows have a blank identifier")
        if dups:
            warns.append(f"{dups} duplicate-key rows (the same file loaded twice?)")
        status = "FAIL" if fails else "NO_DATA" if in_month == 0 else "WARN" if warns else "PASS"
        if in_month == 0:
            warns.append(f"no rows for {year_month}")
        return (table, total, in_month, no_month, blank_ids, dups, status, "; ".join(fails + warns))
    except Exception as e:
        return (table, None, None, None, None, None, "ERROR", str(e)[:500])


ingestion_results = []
if layer in ("ALL", "INGESTION"):
    ingestion_results = run_parallel(check_stage, list(STAGE_KEYS))
    display(spark.createDataFrame(ingestion_results, INGESTION_SCHEMA))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Reconciliation rules
# MAGIC To add a table, add a `stage_rule(...)` line. A rule has:
# MAGIC - `steps`: how source rows become expected rows. The change in row count at each step is reported.
# MAGIC - `kind`: **exact** (source and target must match), **coverage** (extra rows fail, missing rows warn),
# MAGIC   **contained** (every target key must exist in the source)

# COMMAND ----------

# DBTITLE 1,Rule definitions
def rule(id, layer, source, target, keys, steps, basis, kind="exact", requires=None, target_filter="TRUE",
         target_month="SOURCE_LOAD_MONTH", many=False, match_rows=False, check_bid=False, note=""):
    """
    target_month : target column holding the load month, or None for a table without one
    many         : several target rows per key are normal, so do not report duplicates
    match_rows   : also require the plain row counts to be equal
    check_bid    : warn when MEMBER_BID was not resolved (the load writes 0)
    """
    return dict(id=id, layer=layer, source=source, target=target, keys=keys, steps=steps, basis=basis, kind=kind,
                requires=(requires or [source]) + [target], target_filter=target_filter, target_month=target_month,
                many=many, match_rows=match_rows, check_bid=check_bid, note=note)


def stage_rule(id, stage, target, keys, basis="inferred", **kwargs):
    """Stage table to transformation table, one target row per key."""
    source = f"ingestion.{stage}"
    steps = [("source", f"SELECT * FROM {fq(source)} WHERE {month_filter()}")]
    return rule(id, "TRANSFORMATION", source, f"transformation.{target}", keys, steps, basis, **kwargs)


def enrollment_steps():
    """Mirrors part 2 of ingestion_to_transformation_sql/member.sql."""
    stage = fq("ingestion.stage_member_enrollment")
    target = fq("transformation.member_enrollment")
    begin_dt, end_dt = parse_date("COVRG_BEGIN_DT"), parse_date("COVRG_END_DT")
    raw = f"SELECT * FROM {stage} WHERE {month_filter()}"
    with_plan = f"{raw} AND COALESCE(TRIM(PLAN_ID), '') <> ''"
    deduped = f"""
        SELECT * FROM (
            SELECT *, {begin_dt} AS begin_dt, {end_dt} AS end_dt,
                ROW_NUMBER() OVER (
                    PARTITION BY TRIM(HOME_PLAN_ID_CD), TRIM(MEMB_ID_CD), {begin_dt},
                                 TRIM(PROD_ID_CD), TRIM(PROD_TYPE_CD), TRIM(SUB_ID)
                    ORDER BY COALESCE(UPDATED_DATE, CREATED_DATE, current_timestamp()) DESC, {end_dt} DESC
                ) AS rn
            FROM ({with_plan})
        ) WHERE rn = 1"""
    valid = f"SELECT * FROM ({deduped}) WHERE begin_dt <= end_dt"
    # The load ends open-ended spans (9999-12-31) in the year it ran, so use that year, not today's
    load_year = f"""(SELECT COALESCE(MAX(YEAR(LOAD_DATE)), YEAR(current_date()))
                     FROM {target} WHERE {month_filter()})"""
    split = f"""
        SELECT *, GREATEST(begin_dt, make_date(yr, 1, 1)) AS split_begin_dt
        FROM (
            SELECT *, explode(sequence(YEAR(begin_dt), GREATEST(YEAR(begin_dt), last_year))) AS yr
            FROM (
                SELECT v.*, CASE WHEN YEAR(end_dt) >= 9999 THEN ly.load_year ELSE YEAR(end_dt) END AS last_year
                FROM ({valid}) v CROSS JOIN (SELECT {load_year} AS load_year) ly
            )
        )"""
    return [("source", raw), ("blank PLAN_ID", with_plan), ("duplicates", deduped),
            ("invalid coverage dates", valid), ("split by year", split)]


def claim_steps(claims, child=None, by_line=False):
    """Mirrors facility.sql, professional.sql and pharmacy.sql: latest version of each claim (or claim line), no voids,
    and only child rows with the same adjustment number."""
    line_key = ", TRIM(CLM_LN_NUM)" if by_line else ""
    header = f"SELECT * FROM {fq(f'ingestion.{claims}')} WHERE {month_filter()}"
    latest = f"""
        SELECT * FROM (
            SELECT *, ROW_NUMBER() OVER (
                PARTITION BY TRIM(HOME_PLAN_ID_CD), TRIM(CLM_ID_CD){line_key}
                ORDER BY COALESCE(UPDATED_DATE, CREATED_DATE, current_timestamp()) DESC) AS rn
            FROM ({header})
        ) WHERE rn = 1"""
    active = f"SELECT * FROM ({latest}) WHERE COALESCE(TRIM(VOID_IND), '') <> 'V'"
    if not child:
        return [("source", header), ("older versions", latest), ("voided claims", active)]
    lines = f"SELECT * FROM {fq(f'ingestion.{child}')} WHERE {month_filter()}"
    return [("source", lines),
            ("no matching active claim",
             f"""SELECT c.* FROM ({lines}) c LEFT SEMI JOIN ({active}) h
                 ON TRIM(h.HOME_PLAN_ID_CD) = TRIM(c.HOME_PLAN_ID_CD) AND TRIM(h.CLM_ID_CD) = TRIM(c.CLM_ID_CD)
                 AND TRIM(h.ADJ_SEQ_NUM) = TRIM(c.ADJ_SEQ_NUM)""")]


def mao_diag_steps():
    """One row per non-blank diagnosis code (DIAG_CODE_01 to DIAG_CODE_38)."""
    codes = ", ".join(f"TRIM(DIAG_CODE_{i:02d})" for i in range(1, 39))
    raw = f"SELECT * FROM {fq('ingestion.stage_medicare_mao')} WHERE {month_filter()}"
    return [("source", raw),
            ("one row per diagnosis",
             f"SELECT * FROM (SELECT ICN, explode(array({codes})) AS DIAG_CODE FROM ({raw})) "
             f"WHERE COALESCE(DIAG_CODE, '') <> ''")]


def medical_claims_steps():
    """Mirrors qualifying_claims.py: claim lines whose member has enrollment in the same month."""
    header, detail, prof, enrollment = (
        fq(f"transformation.{t}") for t in ("facility_header", "facility_detail", "professional", "member_enrollment"))
    enrolled = f"SELECT MEMBER_BID FROM {enrollment} WHERE {month_filter()}"
    raw = f"""
        SELECT FACILITY_BID AS CLAIM_BID, CLM_LN_NUM, 'F' AS src FROM {detail} WHERE {month_filter()}
        UNION ALL
        SELECT PROFESSIONAL_BID, CLM_LN_NUM, 'P' FROM {prof} WHERE {month_filter()}"""
    eligible = f"""
        SELECT d.FACILITY_BID AS CLAIM_BID, d.CLM_LN_NUM, CAST(h.CLM_TP_CD AS STRING) AS CLM_TP_CD
        FROM {detail} d
        JOIN {header} h ON h.FACILITY_BID = d.FACILITY_BID
        WHERE {month_filter('d.SOURCE_LOAD_MONTH')} AND {month_filter('h.SOURCE_LOAD_MONTH')}
          AND try_cast(h.CLM_TP_CD AS INT) IN (1, 2)
          AND h.MEMBER_BID IN ({enrolled})
        UNION ALL
        SELECT PROFESSIONAL_BID, CLM_LN_NUM, '3' FROM {prof}
        WHERE {month_filter()} AND MEMBER_BID IN ({enrolled})"""
    return [("source", raw), ("no enrollment, no header or claim type not 1/2", eligible)]


def all_rows(table):
    return [("source", f"SELECT * FROM {fq(table)}")]


def month_rows(table, extra="TRUE"):
    return [("source", f"SELECT * FROM {fq(table)} WHERE {month_filter()} AND {extra}")]


MEMBER_KEY = K("HOME_PLAN_ID_CD", "MEMB_ID_CD")
NOT_PSEUDO = "COALESCE(TRIM(PSEUDO_CLAIM_TYPE), '') = ''"

RULES = [
    # ---- Ingestion -> Transformation: member ----
    stage_rule("T01", "stage_member", "member_id",
               K("HOME_PLAN_ID_CD", "MEMB_ID_CD=MEMBER_ID_CD", "PERSON_ID_CD=PERSON_ID"), "code", target_month=None,
               note="Cumulative table: only this month's members are compared"),
    stage_rule("T02", "stage_member", "member", MEMBER_KEY, "code", check_bid=True),
    rule("T03", "TRANSFORMATION", "ingestion.stage_member_enrollment", "transformation.member_enrollment",
         K("HOME_PLAN_ID_CD", "MEMB_ID_CD", "split_begin_dt=COVRG_BEGIN_DT:date", "PROD_ID_CD", "PROD_TYPE_CD",
           "SUB_ID"),
         enrollment_steps(), "code", check_bid=True),
    stage_rule("T04", "stage_member_enrollment_history", "member_enrollment_history",
               STAGE_KEYS["stage_member_enrollment_history"], "code", check_bid=True,
               note="The load keeps the first SOURCE_LOAD_MONTH when it updates a row"),

    # ---- Ingestion -> Transformation: claims and other ----
    rule("T05", "TRANSFORMATION", "ingestion.stage_facility_header", "transformation.facility_header",
         STAGE_KEYS["stage_facility_header"], claim_steps("stage_facility_header"), "code", check_bid=True,
         note="Claims whose provider or location is not in risk_prov / risk_location show as missing"),
    rule("T06", "TRANSFORMATION", "ingestion.stage_facility_detail", "transformation.facility_detail",
         STAGE_KEYS["stage_facility_detail"], claim_steps("stage_facility_header", "stage_facility_detail"), "code",
         requires=["ingestion.stage_facility_detail", "ingestion.stage_facility_header"]),
    rule("T07", "TRANSFORMATION", "ingestion.stage_facility_diag", "transformation.facility_diag",
         STAGE_KEYS["stage_facility_diag"], claim_steps("stage_facility_header", "stage_facility_diag"), "code",
         requires=["ingestion.stage_facility_diag", "ingestion.stage_facility_header"]),
    rule("T08", "TRANSFORMATION", "ingestion.stage_professional", "transformation.professional",
         STAGE_KEYS["stage_professional"], claim_steps("stage_professional", by_line=True), "code", check_bid=True,
         note="Lines whose provider or location is not in risk_prov / risk_location show as missing"),
    rule("T09", "TRANSFORMATION", "ingestion.stage_professional_diag", "transformation.professional_diag",
         STAGE_KEYS["stage_professional_diag"], claim_steps("stage_professional", "stage_professional_diag", by_line=True),
         "code", requires=["ingestion.stage_professional_diag", "ingestion.stage_professional"]),
    rule("T10", "TRANSFORMATION", "ingestion.stage_pharmacy", "transformation.pharmacy",
         STAGE_KEYS["stage_pharmacy"], claim_steps("stage_pharmacy", by_line=True), "code", check_bid=True,
         note="Lines whose billing provider, prescriber or pharmacy is not in risk_prov show as missing"),
    stage_rule("T11", "stage_provider", "provider", STAGE_KEYS["stage_provider"], "code", target_month=None,
               note="Providers not in risk_prov show as missing. Updated rows keep their first SOURCE_LOAD_MONTH, "
                    "so only this month's providers are compared, against all months"),
    stage_rule("T12", "stage_location", "location", STAGE_KEYS["stage_location"], "code", target_month=None,
               note="Locations not in risk_location / risk_prov show as missing. Updated rows keep their first "
                    "SOURCE_LOAD_MONTH, so only this month's locations are compared, against all months"),
    stage_rule("T13", "stage_designated_provider", "designated_primary_provider",
               STAGE_KEYS["stage_designated_provider"], "code", check_bid=True,
               note="Providers not in risk_prov are dropped by the load and show as missing"),
    stage_rule("T14", "stage_lab", "lab", STAGE_KEYS["stage_lab"], check_bid=True),
    stage_rule("T15", "stage_quality_events", "quality_events", STAGE_KEYS["stage_quality_events"], check_bid=True),
    stage_rule("T16", "stage_health_events", "health_events", STAGE_KEYS["stage_health_events"], check_bid=True),
    stage_rule("T17", "stage_mmr", "mmr", K("CONTRACT_NUMBER", "RUN_DATE:date", "PAYMENT_DATE:date"),
               many=True, match_rows=True),
    stage_rule("T18", "stage_medicare_mao", "mao_claims", STAGE_KEYS["stage_medicare_mao"], check_bid=True),
    rule("T19", "TRANSFORMATION", "ingestion.stage_medicare_mao", "transformation.mao_claim_diag",
         K("ICN", "DIAG_CODE"), mao_diag_steps(), "inferred"),

    # ---- Within transformation ----
    rule("T20", "TRANSFORMATION", "transformation.facility_detail + professional", "transformation.medical_claims",
         K("CLAIM_BID:num", "CLM_LN_NUM:num", "CLM_TP_CD:num"), medical_claims_steps(), "code",
         requires=[f"transformation.{t}" for t in
                   ("facility_header", "facility_detail", "professional", "member_enrollment")],
         target_filter=NOT_PSEUDO, check_bid=True),

    # ---- Transformation -> Curation ----
    rule("C01", "CURATION", "transformation.member", "curation.risk_member", MEMBER_KEY,
         month_rows("transformation.member") + [
             ("not enrolled this month",
              f"""SELECT m.* FROM {fq('transformation.member')} m
                  LEFT SEMI JOIN (SELECT * FROM {fq('transformation.member_enrollment')} WHERE {month_filter()}) e
                      ON e.HOME_PLAN_ID_CD = m.HOME_PLAN_ID_CD AND e.MEMB_ID_CD = m.MEMB_ID_CD
                  WHERE {month_filter('m.SOURCE_LOAD_MONTH')}""")],
         "inferred", kind="coverage", many=True,
         requires=["transformation.member", "transformation.member_enrollment"],
         note="One row per member coverage span"),
    rule("C02", "CURATION", "transformation.medical_claims", "curation.risk_member_diag",
         K("HOME_PLAN_ID_CD", "CLM_ID_CD"), month_rows("transformation.medical_claims", NOT_PSEUDO),
         "inferred", kind="coverage", many=True,
         target_filter=f"{NOT_PSEUDO} AND COALESCE(SUPPLEMENTAL_DIAG_FLAG, 'N') <> 'Y'",
         note="Claims without a diagnosis have no row here"),
    rule("C03", "CURATION", "curation.risk_member", "curation.risk_member_diag", K("RISK_MEMBER_ID:num"),
         all_rows("curation.risk_member"), "inferred", kind="contained", many=True),

    # ---- Within curation: every scored or flagged member must exist in risk_member ----
    rule("C04", "CURATION", "curation.risk_member", "curation.risk_member_hcc",
         K("RISK_MEMBER_ID=MEMBER_BID:num"), all_rows("curation.risk_member"), "inferred",
         kind="contained", many=True, target_month=None),
    rule("C05", "CURATION", "curation.risk_member", "curation.risk_member_hcc_summary",
         K("RISK_MEMBER_ID=MEMBER_BID:num"), all_rows("curation.risk_member"), "inferred",
         kind="contained", many=True, target_month=None),
    rule("C06", "CURATION", "curation.risk_member", "curation.risk_member_output",
         K("RISK_MEMBER_ID:num"), all_rows("curation.risk_member"), "inferred",
         kind="contained", many=True, target_month="YEAR_MONTH"),
    rule("C07", "CURATION", "curation.risk_member", "gap_curation.risk_member_hcc_suppressed",
         K("RISK_MEMBER_ID=MEMBER_BID:num"), all_rows("curation.risk_member"), "inferred",
         kind="contained", many=True, target_month=None),
    rule("C08", "CURATION", "curation.risk_member", "gap_curation.suspected_gaps",
         K("RISK_MEMBER_ID=MEMBER_BID:num"), all_rows("curation.risk_member"), "inferred",
         kind="contained", many=True, target_month=None),
]

# COMMAND ----------

# DBTITLE 1,Reconciliation engine
RESULT_SCHEMA = ("id STRING, layer STRING, source STRING, target STRING, source_rows BIGINT, "
                 "source_to_expected STRING, expected_rows BIGINT, target_rows BIGINT, missing BIGINT, extra BIGINT, "
                 "in_other_month BIGINT, target_duplicates BIGINT, unresolved_member_bid BIGINT, status STRING, "
                 "reason STRING, rule_basis STRING, kind STRING, note STRING")


def comparison_sql(r):
    """One row per key found on either side."""
    in_month = month_filter(r["target_month"]) if r["target_month"] else "TRUE"
    bad_bid = "COALESCE(MEMBER_BID, 0) = 0" if r["check_bid"] else "FALSE"
    key_cols = ", ".join(f"k{i}" for i in range(len(r["keys"])))
    return f"""
        SELECT {key_cols}, s.in_source, t.n_all, t.n_month, t.n_bad_bid
        FROM (SELECT DISTINCT {key_select(r['keys'], 0)}, 1 AS in_source FROM ({r['steps'][-1][1]})) s
        FULL OUTER JOIN (
            SELECT {key_cols}, COUNT(*) AS n_all, COUNT_IF(in_month) AS n_month, COUNT_IF(in_month AND bad_bid) AS n_bad_bid
            FROM (
                SELECT {key_select(r['keys'], 1)}, ({in_month}) AS in_month, ({bad_bid}) AS bad_bid
                FROM {fq(r['target'])} WHERE {r['target_filter']}
            ) GROUP BY {key_cols}
        ) t USING ({key_cols})"""


def reconcile(r):
    head = (r["id"], r["layer"], r["source"], r["target"])
    tail = (r["basis"], r["kind"], r["note"])
    try:
        absent = missing_tables(r["requires"])
        if absent:
            return head + (None,) * 9 + ("TABLE_MISSING", f"not found: {', '.join(absent)}") + tail

        # A table without a load month holds other months too, so only judge it on the source keys
        whole_table = r["kind"] == "exact" and not r["target_month"]
        c = spark.sql(f"""
            SELECT COUNT_IF(in_source = 1) AS expected,
                   COUNT_IF(in_source = 1 AND n_all IS NULL) AS missing,
                   COUNT_IF(in_source = 1 AND n_all > 0 AND n_month = 0) AS other_month,
                   COUNT_IF(in_source IS NULL AND n_month > 0) AS extra,
                   COALESCE(SUM(IF({'in_source = 1' if whole_table else 'TRUE'}, n_month, 0)), 0) AS target_rows,
                   COALESCE(SUM(IF({'in_source = 1' if whole_table else 'TRUE'},
                                   GREATEST(n_month - 1, 0), 0)), 0) AS dups,
                   COALESCE(SUM(n_bad_bid), 0) AS bad_bid
            FROM ({comparison_sql(r)})
        """).collect()[0]

        # Explain how source rows became expected rows
        counts = [count(sql) for _, sql in r["steps"]]
        changes = [(label, after - before)
                   for (label, _), before, after in zip(r["steps"][1:], counts, counts[1:])]
        changes.append(("repeated keys", c.expected - counts[-1]))
        explained = "; ".join(f"{label}: {delta:+d}" for label, delta in changes if delta)

        exact, contained = r["kind"] == "exact", r["kind"] == "contained"
        extra = None if whole_table else c.extra
        missing, other_month = (None, None) if contained else (c.missing, c.other_month)
        dups = None if r["many"] else c.dups
        bad_bid = c.bad_bid if r["check_bid"] else None

        fails, warns = [], []
        if missing:
            (fails if exact else warns).append(f"{missing} expected keys missing from target")
        if extra:
            fails.append(f"{extra} target keys not in source")
        if dups:
            fails.append(f"{dups} duplicate rows in target")
        if r["match_rows"] and counts[-1] != c.target_rows:
            fails.append(f"row count {counts[-1]} in source vs {c.target_rows} in target")
        if other_month:
            warns.append(f"{other_month} keys are in target under a different load month")
        if bad_bid:
            warns.append(f"{bad_bid} rows have no MEMBER_BID (0 or NULL)")

        if fails:
            status = "FAIL"
        elif c.target_rows == 0 and (contained or c.expected == 0):
            status, warns = "NO_DATA", warns + ["nothing to compare"]
        else:
            status = "WARN" if warns else "PASS"
        return head + (counts[0], explained, c.expected, c.target_rows, missing, extra, other_month, dups, bad_bid,
                       status, "; ".join(fails + warns)) + tail
    except Exception as e:
        return head + (None,) * 9 + ("ERROR", str(e)[:500]) + tail


def show_exceptions(rule_id, limit=20):
    """Shows sample keys behind a mismatch. Contains PHI (member and claim IDs)."""
    r = next(x for x in RULES if x["id"] == rule_id)
    names = ", ".join(f"k{i} AS {k[1]}" for i, k in enumerate(r["keys"]))
    issue = f"""CASE WHEN in_source = 1 AND n_all IS NULL {"AND FALSE" if r['kind'] == 'contained' else ''}
                         THEN 'missing from target'
                     WHEN in_source IS NULL AND n_month > 0
                         {"AND FALSE" if r['kind'] == 'exact' and not r['target_month'] else ''} THEN 'not in source'
                     WHEN n_month > 1 AND in_source = 1 {"AND FALSE" if r['many'] else ''}
                         THEN 'duplicate in target' END"""
    display(spark.sql(f"""
        SELECT * FROM (SELECT {issue} AS issue, {names}, n_month AS target_rows FROM ({comparison_sql(r)}))
        WHERE issue IS NOT NULL LIMIT {int(limit)}"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Results
# MAGIC When a check has no duplicates allowed, the numbers always add up:
# MAGIC `target_rows = expected_rows − missing − in_other_month + extra + target_duplicates`

# COMMAND ----------

# DBTITLE 1,Reconciliation results
recon_results = []
if layer != "INGESTION":
    recon_results = run_parallel(reconcile, [r for r in RULES if layer in ("ALL", r["layer"])])
    display(spark.createDataFrame(recon_results, RESULT_SCHEMA))

# COMMAND ----------

# DBTITLE 1,Sample keys for failed checks (only when sample_rows > 0)
STATUS = [f.split()[0] for f in RESULT_SCHEMA.split(", ")].index("status")
if sample_rows > 0:
    for row in recon_results:
        if row[STATUS] == "FAIL":
            print(f"{row[0]}: {row[2]} -> {row[3]} | {row[STATUS + 1]}")
            show_exceptions(row[0], sample_rows)

# COMMAND ----------

# DBTITLE 1,Summary
all_checks = [(r[0], r[-2], r[-1]) for r in ingestion_results] + \
             [(f"{r[0]} {r[2]} -> {r[3]}", r[STATUS], r[STATUS + 1]) for r in recon_results]

totals = {}
for _, status, _ in all_checks:
    totals[status] = totals.get(status, 0) + 1

summary = f"{plan_name} {year_month}: " + ", ".join(f"{k}={v}" for k, v in sorted(totals.items()))
print(summary)
for name, status, reason in all_checks:
    if status != "PASS":
        print(f"  [{status}] {name}: {reason}")

# TABLE_MISSING counts as a failure too: an absent table must not look like a clean run
if fail_on_mismatch and any(totals.get(s) for s in ("FAIL", "ERROR", "TABLE_MISSING")):
    raise Exception(f"Reconciliation failed. {summary}")
