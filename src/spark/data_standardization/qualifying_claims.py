# Databricks notebook source
# MAGIC %md
# MAGIC # Qualifying Claims
# MAGIC Reads facility and professional claims for one source load month, flags the qualifying
# MAGIC claims, and upserts the result into `transformation.medical_claims`.
# MAGIC
# MAGIC **Runs after:** `ingestion_to_transformation`
# MAGIC
# MAGIC | Parameter | Description |
# MAGIC |---|---|
# MAGIC | `env` | Environment, selects `config/environments/<env>/values.yaml` |
# MAGIC | `plan_name` | Plan schema prefix, `non_anthem` means no prefix |
# MAGIC | `source_load_month` / `source_load_year` | Month to process, combined as `YYYY_MM` |

# COMMAND ----------

# DBTITLE 1,Parameters
from datetime import datetime

# Risk score model should be able to run for the current and past 3 years
current_year = datetime.now().year
three_years_ago = current_year - 3

dbutils.widgets.dropdown("env", "DEV", ["DEV", "QA", "STG", "PROD"], "Environment")
dbutils.widgets.text("plan_name", "non_anthem", "Plan Name")
dbutils.widgets.dropdown("source_load_month", "01", [f"{i:02d}" for i in range(1, 13)], "Source Load Month")
dbutils.widgets.dropdown(
    "source_load_year", str(current_year),
    [str(y) for y in range(three_years_ago, current_year + 1)], "Source Load Year"
)

# COMMAND ----------

# DBTITLE 1,Imports
import sys
import time

from pyspark.sql.window import Window
from pyspark.sql.functions import (
    broadcast, coalesce, col, current_timestamp, lit, row_number, trim, upper, when, year
)

# Add project root to path for imports
sys.path.insert(0, '/Workspace/Repos/DEV/popA')

from src.spark.helpers.config_util import get_config_yaml
from src.spark.helpers.databricks_util import get_plan_name, read_table, upsert_delta_update_columns
from src.spark.helpers.logger_util import get_logger
from src.spark.data_standardization.qualifying_transformation import (
    join_facility_and_enrollment, filter_outpatient_claims, filter_inpatient_claims,
    process_facility_claims, process_profother_claims
)

# Initialize logger
logger = get_logger()

# COMMAND ----------

# DBTITLE 1,Load parameters and configuration
try:
    start_time = time.time()
    logger.info("Starting Qualifying Claims ...")

    env = dbutils.widgets.get("env").strip().lower()
    plan_name = dbutils.widgets.get("plan_name").strip().lower()
    selected_month = dbutils.widgets.get("source_load_month")
    selected_year = dbutils.widgets.get("source_load_year")

    # Load configuration
    config = get_config_yaml(f"../../../config/environments/{env}/values.yaml")
    col_map_config = get_config_yaml("../../../config/sql/file_read_meta.yaml")

    catalog = config["catalog"]
    reference_schema = config["config_schema"]
    schema_transformation = get_plan_name(plan_name) + "transformation"
    year_month = f"{selected_year}_{selected_month}"

    spark.sql(f"USE CATALOG {catalog}")
    account_name = spark.sql("SELECT current_user()").collect()[0][0]
    logger.info(f"Catalog: {catalog}, Schema: {schema_transformation}, Month Year: {year_month}")

except Exception as e:
    logger.error(f"Unexpected error occurred: {str(e)}")
    raise Exception(f"Failed to load : {str(e)}") from e

# COMMAND ----------

# DBTITLE 1,Facility claims
try:
    # ------------------------------------------------------------
    # Step 1: Read source tables
    # ------------------------------------------------------------
    facility = read_table(
        spark, schema_transformation, "FACILITY_HEADER", None,
        filter_condition=[col("SOURCE_LOAD_MONTH") == year_month],
        is_table_mandatory=False
    ).drop(
        "CREATED_DATE", "CREATED_BY", "UPDATED_DATE", "UPDATED_BY",
        "ADJ_SEQ_NUM", "CLM_ID_CD", "HOME_PLAN_ID_CD", "VALIDATED_TIMESTAMP",
        "LOAD_DATE", "PMT_AMT", "SOURCE_LOAD_MONTH"
    )

    facility_detail = read_table(
        spark, schema_transformation, "FACILITY_DETAIL", None,
        filter_condition=[col("SOURCE_LOAD_MONTH") == year_month],
        is_table_mandatory=False
    ).drop("ALLWD_AMT")

    member_enrollment = read_table(
        spark, schema_transformation, "MEMBER_ENROLLMENT", col_map_config["MEMBER_ENROLLMENT_COLUMNS"],
        filter_condition=[col("SOURCE_LOAD_MONTH") == year_month],
        is_table_mandatory=False
    )

    ref_visit_type_rbcs_df = read_table(
        spark, reference_schema, "REF_VISIT_TYPE_RBCS", col_map_config["REF_VISIT_TYPE_RBCS_COLUMNS"],
        is_table_mandatory=False
    )

    ref_place_of_service_tob_df = read_table(
        spark, reference_schema, "REF_PLACE_OF_SERVICE_TOB", col_map_config["REF_PLACE_OF_SERVICE_TOB_COLUMNS"],
        is_table_mandatory=False
    )

    # ------------------------------------------------------------
    # Step 2: Join facility tables and filter by claim type
    # ------------------------------------------------------------
    joined_facility_df = join_facility_and_enrollment(facility, member_enrollment) \
        .filter(col("CLM_TP_CD").isin(1, 2))

    # Split inpatient and outpatient
    in_patient = joined_facility_df.filter(col("CLM_TP_CD") == 1)
    out_patient = joined_facility_df.filter(col("CLM_TP_CD") == 2)

    # ------------------------------------------------------------
    # Step 3: Apply filters and process claims
    # ------------------------------------------------------------
    outpatient_claims = filter_outpatient_claims(out_patient)
    inpatient_claims = filter_inpatient_claims(in_patient)

    risk_proc_qualify = read_table(
        spark, reference_schema, "ref_risk_proc_qualifying", None,
        filter_condition=[col("CMS_ELIGIBILITY_FLAG") == 1, upper(trim(col("IS_ACTIVE_FLAG"))) == "Y"],
        is_table_mandatory=False
    )

    facility_joined_detail_df = facility_detail.join(
        outpatient_claims.union(inpatient_claims), on="FACILITY_BID", how="left"
    )

    final_facility_claims = process_facility_claims(facility_joined_detail_df, risk_proc_qualify)

    # ------------------------------------------------------------
    # Step 4: Add additional columns and rename
    # ------------------------------------------------------------
    facility_df = final_facility_claims \
        .withColumn("BUNDLED", lit("")) \
        .withColumn("TOT_UNITS_CNT", lit(None).cast("decimal(9,0)")) \
        .withColumn("PLACE_OF_SERV_CD", lit("")) \
        .withColumn(
            "PROGRAM",
            when(col("POP_ID") == "05", "CMS")
            .when(col("POP_ID").isin("01", "02", "03", "04"), "HHS")
            .otherwise("UNK")
        ) \
        .withColumn("RISK_YEAR", year(col("STMT_THRU_DT"))) \
        .withColumn("CREATED_DATE", current_timestamp()) \
        .withColumn("CREATED_BY", lit(account_name)) \
        .withColumn("UPDATED_DATE", current_timestamp()) \
        .withColumn("UPDATED_BY", lit(account_name)) \
        .withColumn("PLAN_NAME", lit(plan_name)) \
        .withColumnRenamed("FACILITY_BID", "CLAIM_BID")

    logger.info("Facility claims processing completed successfully.")

except Exception as e:
    logger.error(f"Error occurred during facility claims processing: {str(e)}")
    raise Exception(f"Failed during facility claims processing: {str(e)}") from e

# COMMAND ----------

# DBTITLE 1,Professional claims
try:
    # ------------------------------------------------------------
    # Step 1: Read Professional Claims Table
    # ------------------------------------------------------------
    profother = read_table(
        spark, schema_transformation, "PROFESSIONAL", None,
        filter_condition=[col("SOURCE_LOAD_MONTH") == year_month],
        is_table_mandatory=False
    ).withColumnRenamed("SERV_FROM_DT", "FIRST_SERV_DT") \
     .withColumnRenamed("SERV_END_DT", "LAST_SERV_DT")

    # ------------------------------------------------------------
    # Step 2: Process non-pseudo claims
    # ------------------------------------------------------------
    final_profother_df = process_profother_claims(
        profother, member_enrollment, risk_proc_qualify
    )

    # ------------------------------------------------------------
    # Step 3: Add audit and metadata columns
    # ------------------------------------------------------------
    profother_df = final_profother_df \
        .withColumn("BUNDLED", lit("")) \
        .withColumn("DISCH_STUS_CD", lit("")) \
        .withColumn("TP_OF_BILL_CD", lit("")) \
        .withColumn("DRG_CD", lit("")) \
        .withColumn("REV_CD", lit("")) \
        .withColumn("TOT_UNITS_VAL", lit(None).cast("decimal(9,0)")) \
        .withColumn("ADMIT_SRC_CD", lit("")) \
        .withColumn("BRTHWG_CD", lit("")) \
        .withColumn("STMT_FROM_DT", lit(None).cast("date")) \
        .withColumn("STMT_THRU_DT", lit(None).cast("date")) \
        .withColumn(
            "PROGRAM",
            when(col("POP_ID") == "05", "CMS")
            .when(col("POP_ID").isin("01", "02", "03", "04"), "HHS")
            .otherwise("UNK")
        ) \
        .withColumn("RISK_YEAR", year(col("LAST_SERV_DT"))) \
        .withColumn("CREATED_DATE", current_timestamp()) \
        .withColumn("CREATED_BY", lit(account_name)) \
        .withColumn("UPDATED_DATE", current_timestamp()) \
        .withColumn("UPDATED_BY", lit(account_name)) \
        .withColumn("PLAN_NAME", lit(plan_name)) \
        .withColumnRenamed("PROFESSIONAL_BID", "CLAIM_BID")

    logger.info("Professional claims processing completed successfully.")

except Exception as e:
    logger.error(f"Error occurred during profother claims processing: {str(e)}")
    raise Exception(f"Failed during professional claims processing: {str(e)}") from e

# COMMAND ----------

# DBTITLE 1,Combine, enrich and upsert into medical_claims
try:
    medical_claims_df = facility_df.select(col_map_config["QUALIFIED_FACILITY_COLUMNS"]) \
        .unionByName(profother_df.select(col_map_config["QUALIFIED_PROFOTHER_COLUMNS"])) \
        .withColumn("PSEUDO_CLAIM_TYPE", lit(""))

    # Enrich with Visit Type ID
    medical_claims_df = (
        medical_claims_df
        .join(
            broadcast(ref_visit_type_rbcs_df.select("VISIT_TYPE_ID", "HCPCS_CD", "HCPCS_CD_ADD_DT", "HCPCS_CD_END_DT")),
            (col("CPT_AND_HCPCS_CD") == col("HCPCS_CD")) &
            (
                (
                    (col("CLM_TP_CD") == '3') &
                    (col("LAST_SERV_DT").between(col("HCPCS_CD_ADD_DT"), col("HCPCS_CD_END_DT")))
                ) |
                (
                    (col("CLM_TP_CD").isin('1', '2')) &
                    (col("STMT_THRU_DT").between(col("HCPCS_CD_ADD_DT"), col("HCPCS_CD_END_DT")))
                )
            ),
            "left"
        )
        .withColumn("VISIT_TYPE_ID", coalesce(col("VISIT_TYPE_ID"), lit(None).cast("smallint")))
        .drop("HCPCS_CD", "HCPCS_CD_ADD_DT", "HCPCS_CD_END_DT")
    )

    # Enrich with Place of Service Code (only for Facility - inpatient/outpatient claims)
    medical_claims_df = (
        medical_claims_df
        .join(
            broadcast(ref_place_of_service_tob_df.select(
                col("TYPE_OF_BILL_CD").alias("REF_TOB"),
                col("PLACE_OF_SERVICE_CD").alias("POS_NEW")
            )),
            col("TP_OF_BILL_CD") == col("REF_TOB"),
            "left"
        )
        .withColumn(
            "PLACE_OF_SERV_CD",
            when(col("CLM_TP_CD").isin('1', '2'), coalesce(col("POS_NEW"), col("PLACE_OF_SERV_CD")))
            .otherwise(col("PLACE_OF_SERV_CD"))
        )
        .drop("REF_TOB", "POS_NEW")
    )

    window_spec = Window.partitionBy("CLAIM_BID", "CLM_LN_NUM", "CLM_TP_CD") \
        .orderBy(coalesce(col("UPDATED_DATE"), col("CREATED_DATE"), current_timestamp()).desc())

    # Deduplicate the DataFrame
    deduped_medical_claims_df = medical_claims_df.withColumn("row_num", row_number().over(window_spec)) \
        .filter(col("row_num") == 1) \
        .drop("row_num")

    # Define upsert condition
    upsert_condition = (
        " coalesce(target.CLAIM_BID,'') = coalesce(source.CLAIM_BID,'') AND "
        " coalesce(target.CLM_TP_CD,'') = coalesce(source.CLM_TP_CD,'') AND "
        " coalesce(target.CLM_LN_NUM,'') = coalesce(source.CLM_LN_NUM,'') "
    )

    # Perform upsert operation and final data will be loaded into medical_claims table
    upsert_delta_update_columns(
        spark, deduped_medical_claims_df, "medical_claims", schema_transformation, upsert_condition
    )

except Exception as e:
    logger.error(f"Error during deduplication or upsert: {e}")
    logger.error("Upsert failed", exc_info=True)
    raise Exception(f"Failed : {str(e)}") from e

# COMMAND ----------

# DBTITLE 1,Execution time
end_time = time.time()
duration = end_time - start_time
logger.info(f"Execution time: {duration:.2f} seconds")
