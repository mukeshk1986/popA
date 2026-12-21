# Databricks notebook source
# MAGIC %md
# MAGIC # MA Model Input Data
# MAGIC Builds `curation.risk_member` and `curation.risk_member_diag`, the inputs of the risk score models.
# MAGIC
# MAGIC Run after `ingestion_to_transformation` and `qualifying_claims`, which fills `transformation.medical_claims`.
# MAGIC
# MAGIC Description of the widgets:
# MAGIC 1. env : select environment
# MAGIC 2. plan_name : plan schema prefix, `non_anthem` means no prefix
# MAGIC 3. source_load_month : Enter month number
# MAGIC 4. source_load_year : Enter year

# COMMAND ----------

from datetime import datetime

# Risk score model should have capability to run scoring for current and past 3 years
current_year = datetime.now().year
three_years_ago = current_year - 3

# COMMAND ----------

dbutils.widgets.dropdown("env", "DEV", ["DEV", "QA", "STG", "PROD"])
dbutils.widgets.text("plan_name", "non_anthem")
dbutils.widgets.text("run_month", "")
dbutils.widgets.text("pipeline_run_id", "")
dbutils.widgets.text("job_run_id", "")
dbutils.widgets.text("bundle_name", "")
dbutils.widgets.text("job_name", "")
dbutils.widgets.text("monitoring_task_key", "")

# Month widget (01 to 12)
dbutils.widgets.dropdown("source_load_month", "01", [f"{i:02d}" for i in range(1, 13)], "Source Load Month")

# Year widget (customize the range as needed)
dbutils.widgets.dropdown("source_load_year", str(current_year),
                         [str(y) for y in range(three_years_ago, current_year + 1)], "Source Load Year")

# COMMAND ----------

plan_name = dbutils.widgets.get("plan_name").strip().lower() or "non_anthem"
env = dbutils.widgets.get("env").strip().lower()
run_month = dbutils.widgets.get("run_month").strip()
selected_month = dbutils.widgets.get("source_load_month")
selected_year = dbutils.widgets.get("source_load_year")

# COMMAND ----------

# DBTITLE 1,Imports
import sys
import time

from pyspark.sql import Window
from pyspark.sql.functions import coalesce, col, current_timestamp, lit, lower, row_number, year

# Add project root to path for imports
sys.path.insert(0, '/Workspace/Repos/DEV/popA')

from src.spark.helpers.config_util import get_config_yaml
from src.spark.helpers.databricks_util import (
    clean_up, get_curation_schema, get_plan_name, read_table, upsert_delta_update_columns
)
from src.spark.helpers.logger_util import get_logger
from src.spark.data_prep.ma_model_input_rules import create_risk_member_df

# get_monitoring_schema / pipeline_monitoring_util are not in this repo yet, so
# monitoring does nothing until they are added (same as load_reference_data_run)
try:
    from src.spark.helpers.databricks_util import get_monitoring_schema
    from src.spark.helpers.pipeline_monitoring_util import log_task_start, log_task_end
except ImportError:
    def get_monitoring_schema(plan_name, run_month):
        return None

    def log_task_start(*args, **kwargs):
        return time.time()

    def log_task_end(*args, **kwargs):
        return None

# COMMAND ----------

# DBTITLE 1,Configuration and setup
logger = get_logger()
start_time = time.time()

monitoring_schema = get_monitoring_schema(plan_name, run_month)
monitoring_catalog = f"pop_{env}"
job_run_id = dbutils.widgets.get("job_run_id").strip()
pipeline_run_id = dbutils.widgets.get("pipeline_run_id").strip() or job_run_id
bundle_name = dbutils.widgets.get("bundle_name").strip()
job_name = dbutils.widgets.get("job_name").strip()
monitoring_task_key = dbutils.widgets.get("monitoring_task_key").strip()
pipeline_log_start_time = log_task_start(
    spark, monitoring_catalog, monitoring_schema, pipeline_run_id, bundle_name, job_name,
    job_run_id, monitoring_task_key, plan_name, run_month, logger
)


def end_task(status, **kwargs):
    """Writes the end of this task to the monitoring tables."""
    log_task_end(
        spark, monitoring_catalog, monitoring_schema, pipeline_run_id, bundle_name, job_name,
        job_run_id, monitoring_task_key, plan_name, run_month, pipeline_log_start_time,
        status=status, logger=logger, **kwargs
    )


def match_on(columns):
    """
    Merge condition on the given columns, where NULL and blank count as equal.
    The cast to string is needed because comparing a date or number with '' fails in ANSI mode.
    """
    return " AND ".join(
        f"coalesce(cast(target.{c} AS STRING), '') = coalesce(cast(source.{c} AS STRING), '')" for c in columns
    )


try:
    logger.info("Starting curated layer...")
    account_name = spark.sql("SELECT current_user()").collect()[0][0]
    config = get_config_yaml(f"../../../config/environments/{env}/values.yaml")
    col_map_config = get_config_yaml("../../../config/sql/file_read_meta.yaml")

    # Read config from YAML
    catalog = config["catalog"]
    config_schema = config["config_schema"]
    silver_schema = get_plan_name(plan_name) + "transformation"
    gold_schema = get_curation_schema(plan_name, "N")
    rename_map = col_map_config["SUPPLEMENTAL_MMR_RENAME_MAP"]
    year_month = f"{selected_year}_{selected_month}"
    logger.info(f"Catalog: {catalog}, from {silver_schema} to {gold_schema}, Month Year: {year_month}")

except Exception as e:
    end_task("FAILED", error_message=str(e))
    raise Exception(f"An error occurred: {e}") from e

# COMMAND ----------

# DBTITLE 1,Load member data
try:
    # Switch to the correct catalog
    spark.sql(f"USE CATALOG {catalog}")

    # Load time_periods table
    time_period_filter = [
        year(col("BEGIN_DATE")) == int(selected_year),
        lower(col("TIME_PERIOD_TYPE_CD")) == "c"
    ]
    # Some versions of time_periods have no IS_ACTIVE_FLAG
    if "IS_ACTIVE_FLAG" in [c.upper() for c in spark.table(f"{config_schema}.time_periods").columns]:
        time_period_filter.append(lower(col("IS_ACTIVE_FLAG")) == "y")

    time_period_df = read_table(
        spark, config_schema, "time_periods", None,
        filter_condition=time_period_filter, is_table_mandatory=True
    )

    # Extract time period value
    time_period_value = time_period_df.select("TIME_PERIOD").first()
    if not time_period_value:
        raise ValueError("No time_period found for the selected year.")
    time_period = int(time_period_value["TIME_PERIOD"])

    # Load member table
    member = read_table(
        spark, silver_schema, "member", col_map_config["MEMBERS_COLUMNS"],
        filter_condition=[col("SOURCE_LOAD_MONTH") == year_month], is_table_mandatory=True
    )

    # Load member_enrollment table
    member_enrollment = read_table(
        spark, silver_schema, "member_enrollment", col_map_config["MEMBER_ENROLLMENT_COLUMNS"],
        filter_condition=[col("SOURCE_LOAD_MONTH") == year_month], is_table_mandatory=True
    )

    # Load supplemental MMR table: the latest month of each year for every member
    supplemental_mmr = spark.sql(f"""
        SELECT *
        FROM (
            SELECT
                t.*,
                ROW_NUMBER() OVER (
                    PARTITION BY MEMBER_BID, SUBSTRING(source_load_month, 1, 4)
                    ORDER BY source_load_month DESC
                ) AS rn
            FROM {catalog}.{silver_schema}.mmr t
        ) x
        WHERE rn = 1
    """).drop("MEDICAID_STATUS").drop("MEMBER_BID")

    # Rename columns in supplemental_mmr
    for old_col, new_col in rename_map.items():
        supplemental_mmr = supplemental_mmr.withColumnRenamed(old_col, new_col)

    if supplemental_mmr.limit(1).count() == 0:
        logger.warning("mmr is empty: risk_member gets no OREC, ESRD, Medicaid or model segment values")

    logger.info("Data loaded successfully.")

except Exception as e:
    end_task("FAILED", error_message=str(e))
    raise Exception(f"An error occurred: {e}") from e

# COMMAND ----------

# DBTITLE 1,Risk member processing
# Combines records from member, member_enrollment and supplemental MMR,
# then adds audit columns and upserts the data into the risk_member table in the gold schema.
try:
    risk_member = create_risk_member_df(member, member_enrollment, supplemental_mmr, plan_name, col_map_config)

    # Adding audit columns
    risk_member_df = (
        risk_member
        .withColumn("TIME_PERIOD", lit(time_period))
        .select(col_map_config["RISK_MEMBER_COLUMNS"])
        .withColumn("CREATED_BY", lit(account_name))
        .withColumn("CREATED_DATE", current_timestamp())
        .withColumn("UPDATED_BY", lit(account_name))
        .withColumn("UPDATED_DATE", current_timestamp())
    )

    # BUG - JIRA-736 Adding required columns to retain all coverage dates data into risk_member table
    risk_member_keys = [
        "RISK_MEMBER_ID", "HOME_PLAN_ID_CD", "DEID_MEM_ID", "PERSON_ID_CD", "MEMB_BRTH_DT", "MEMB_GENDER_CD",
        "MEMB_DEATH_DT", "POP_ID", "COVRG_BEGIN_DT", "COVRG_END_DT", "PROD_ID_CD", "PROD_TYPE_CD",
        "MED_BNFT_IND", "PHRMCY_BNFT_IND"
    ]
    window_spec = Window.partitionBy(*risk_member_keys) \
        .orderBy(coalesce(col("UPDATED_DATE"), col("CREATED_DATE"), current_timestamp()).desc())

    # Deduplicate the DataFrame
    deduped_risk_member_df = risk_member_df.withColumn("row_num", row_number().over(window_spec)) \
        .filter(col("row_num") == 1) \
        .drop("row_num")

    upsert_delta_update_columns(
        spark, deduped_risk_member_df, "risk_member", gold_schema, match_on(risk_member_keys)
    )

    risk_member_count = deduped_risk_member_df.count()
    logger.info(f"risk_member: {risk_member_count:,} rows upserted")
    end_task("SUCCESS", obj_count=risk_member_count, obj_type="ROW")
    clean_up(risk_member)

except Exception as e:
    logger.error(f"Error processing risk_member data: {str(e)}")
    end_task("FAILED", error_message=str(e))
    raise Exception(f"Failed to write risk_member transformations: {str(e)}") from e

# COMMAND ----------

# DBTITLE 1,Load claims and diagnoses
try:
    # Load medical claims
    medical_claims = read_table(
        spark, silver_schema, "MEDICAL_CLAIMS", None,
        filter_condition=[col("SOURCE_LOAD_MONTH") == year_month, lower(col("QUALIFY_CLAIMS")) == "y"],
        is_table_mandatory=False
    ).withColumnRenamed("MEMBER_BID", "RISK_MEMBER_ID")

    if medical_claims.limit(1).count() == 0:
        logger.warning(f"No qualified medical_claims for {year_month}: risk_member_diag will get no rows. "
                       "Check that qualifying_claims has run for this month")

    # Load professional diagnosis
    professional_diag = read_table(
        spark, silver_schema, "PROFESSIONAL_DIAG", col_map_config["PROFESSIONAL_DIAG_COLUMNS"],
        filter_condition=[col("SOURCE_LOAD_MONTH") == year_month], is_table_mandatory=False
    ).withColumnRenamed("PROFESSIONAL_BID", "CLAIM_BID") \
     .withColumn("DX_SOURCE", lit(""))

    # Load facility diagnosis
    facility_diag = read_table(
        spark, silver_schema, "FACILITY_DIAG", col_map_config["FACILITY_DIAG_COLUMNS"],
        filter_condition=[col("SOURCE_LOAD_MONTH") == year_month], is_table_mandatory=False
    ).withColumnRenamed("FACILITY_BID", "CLAIM_BID") \
     .withColumn("DX_SOURCE", lit(""))

    # Load supplemental diagnosis, which has no diagnosis type or number
    medicare_mao_diag_supplemental = read_table(
        spark, silver_schema, "SUPPLEMENTAL_CLAIM_DIAG", col_map_config["MEDICARE_MAO_DIAG_SUPPLEMENTAL_COLUMNS"],
        filter_condition=[col("SOURCE_LOAD_MONTH") == year_month], is_table_mandatory=False
    ).withColumnRenamed("SUPPLEMENTAL_BID", "CLAIM_BID") \
     .withColumn("DIAG_TYPE_CD", lit("")) \
     .withColumn("DIAG_NUM", lit("")) \
     .withColumn("DX_SOURCE", lit("SUPPLEMENTAL")) \
     .withColumnRenamed("DIAG_FLAG", "SUPPLEMENTAL_CODE") \
     .withColumnRenamed("DIAG_CODE", "DIAG_CD") \
     .withColumn("ICD_VERSION", col("ICD_VERSION").cast("string")) \
     .withColumnRenamed("ICD_VERSION", "ICD_VER")

    logger.info("Claims and diagnosis tables loaded successfully.")

except Exception as e:
    end_task("FAILED", error_message=str(e))
    raise Exception(f"Error occurred while loading claims data: {str(e)}") from e

# COMMAND ----------

# DBTITLE 1,Join claims with diagnoses
try:
    # ------------------------------------------------------------
    # 1. Combine professional and facility diagnosis tables
    # ------------------------------------------------------------
    diag_union = professional_diag.unionByName(facility_diag).withColumn("SUPPLEMENTAL_CODE", lit("NA"))

    # ------------------------------------------------------------
    # 2. Join medical claims with diagnosis tables for claim types 1, 2, 3
    #    1 - in patient
    #    2 - outpatient
    #    3 - professional
    #    9 - pseudo claims
    # ------------------------------------------------------------
    is_actual_claim = col("CLM_TP_CD").isin("1", "2", "3")
    medical_claims_join_diag = medical_claims.filter(is_actual_claim).join(diag_union, ["CLAIM_BID"], "inner")

    # ------------------------------------------------------------
    # 3. Join medical claims with supplemental diagnosis for claim type 9
    # ------------------------------------------------------------
    medical_claims_join_diag_supplemental = medical_claims.filter(~is_actual_claim) \
        .join(medicare_mao_diag_supplemental, ["CLAIM_BID"], "inner")

    logger.info("Diagnosis unions and joins completed successfully.")

except Exception as e:
    end_task("FAILED", error_message=str(e))
    raise Exception(f"Error occurred during diagnosis union or join: {str(e)}") from e

# COMMAND ----------

# DBTITLE 1,Transform and load claims data
# Adds audit columns to the combined claims data and upserts it into the risk_member_diag delta table.
try:
    medical_claims_final_df = medical_claims_join_diag.unionByName(medical_claims_join_diag_supplemental)

    # Adding audit columns
    risk_member_diag_df = (
        medical_claims_final_df
        .withColumnRenamed("SUPPLEMENTAL_CODE", "SUPPLEMENTAL_DIAG_FLAG")
        .select(col_map_config["RISK_MEMBER_DIAG_COLUMNS"])
        .withColumn("TIME_PERIOD", lit(time_period))
        .withColumn("CREATED_BY", lit(account_name))
        .withColumn("CREATED_DATE", current_timestamp())
        .withColumn("UPDATED_BY", lit(account_name))
        .withColumn("UPDATED_DATE", current_timestamp())
    )

    risk_member_diag_keys = ["MEMB_ID_CD", "HOME_PLAN_ID_CD", "PLAN_NAME", "CLM_ID_CD", "DIAG_CD", "CLM_TP_CD"]
    window_spec = Window.partitionBy(*risk_member_diag_keys) \
        .orderBy(coalesce(col("UPDATED_DATE"), col("CREATED_DATE"), current_timestamp()).desc())

    # Deduplicate the DataFrame
    deduped_risk_member_diag_df = risk_member_diag_df.withColumn("row_num", row_number().over(window_spec)) \
        .filter(col("row_num") == 1) \
        .drop("row_num")

    upsert_delta_update_columns(
        spark, deduped_risk_member_diag_df, "risk_member_diag", gold_schema, match_on(risk_member_diag_keys)
    )

    risk_member_diag_count = deduped_risk_member_diag_df.count()
    logger.info(f"risk_member_diag: {risk_member_diag_count:,} rows upserted")
    end_task("SUCCESS", obj_count=risk_member_diag_count, obj_type="ROW")

except Exception as e:
    logger.error(f"Error during transformations: {str(e)}")
    end_task("FAILED", error_message=str(e))
    raise Exception(f"Failed to write risk_member_diag transformations: {str(e)}") from e

finally:
    # Log total execution time
    elapsed_time = time.time() - start_time
    logger.info(f"Execution time: {elapsed_time:.2f} seconds")
