# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
dbutils.widgets.dropdown("env", "DEV", ["DEV", "QA", "STG", "PROD"])
dbutils.widgets.dropdown("load_reference_data_reference_schema", "BOTH", ["MA", "MA_DASHBOARD", "BOTH"])
dbutils.widgets.text("load_reference_data_tables", "")
dbutils.widgets.text("plan_name", "")
dbutils.widgets.text("run_month", "")
dbutils.widgets.text("pipeline_run_id", "")
dbutils.widgets.text("job_run_id", "")
dbutils.widgets.text("bundle_name", "")
dbutils.widgets.text("job_name", "")
dbutils.widgets.text("monitoring_task_key", "")

# COMMAND ----------

env = dbutils.widgets.get("env").lower()
env_bucket = "pop-" + env
target = dbutils.widgets.get("load_reference_data_reference_schema").strip().upper()
tables_list = dbutils.widgets.get("load_reference_data_tables").lower().strip()
plan_name = dbutils.widgets.get("plan_name").strip().lower()
run_month = dbutils.widgets.get("run_month").strip()

if target not in ("MA", "MA_DASHBOARD", "BOTH"):
    raise ValueError("load_reference_data_reference_schema must be one of MA, MA_DASHBOARD, BOTH")

# COMMAND ----------

# GE validation-rule tables (ge_rules, ge_segmentation_valid_values) live in the
# plan- and run-month-specific monitoring schema, not the shared reference schema
# (see ge_reference_tables.sql). They always ride along with the MA pass.
# Resolve it here so load_ref_data can route those two CSVs correctly.
#
# get_monitoring_schema / pipeline_monitoring_util are not in this repo yet, so
# monitoring degrades to a no-op until they are added.
try:
    from src.spark.helpers.databricks_util import get_monitoring_schema
except ImportError:
    def get_monitoring_schema(plan_name, run_month):
        return None

effective_plan_name = plan_name if plan_name else "non_anthem"
monitoring_schema = get_monitoring_schema(effective_plan_name, run_month)
catalog = f"pop_{env}"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Load all reference data to the respective tables.
# MAGIC
# MAGIC BOTH (default) runs the MA (ma_reference) and MA_DASHBOARD
# MAGIC (ma_dashboard_reference) passes in a single job execution so this
# MAGIC notebook only needs to be kicked off once, not once per schema.
# MAGIC Each CSV is loaded into exactly one schema per run - MA_DASHBOARD's
# MAGIC table set (MA_DASHBOARD_REFERENCE_TABLE_NAMES) is disjoint from
# MAGIC everything else, and re-running the same target is an idempotent
# MAGIC overwrite-per-table (insertInto), so running BOTH repeatedly is safe.

# COMMAND ----------

# DBTITLE 1,Cell 4
from pathlib import Path
import time

from src.spark.helpers.config_util import get_config_yaml
from src.spark.helpers.logger_util import get_logger
from src.spark.helpers.generic_util import load_ref_data, MA_DASHBOARD_REFERENCE_TABLE_NAMES

try:
    from src.spark.helpers.pipeline_monitoring_util import log_task_start, log_task_end
except ImportError:
    def log_task_start(*args, **kwargs):
        return time.time()

    def log_task_end(*args, **kwargs):
        return None

# Initialize logger
logger = get_logger()
job_run_id = dbutils.widgets.get("job_run_id").strip()
pipeline_run_id = dbutils.widgets.get("pipeline_run_id").strip() or job_run_id
bundle_name = dbutils.widgets.get("bundle_name").strip()
job_name = dbutils.widgets.get("job_name").strip()
monitoring_task_key = dbutils.widgets.get("monitoring_task_key").strip()

monitoring_start_time = log_task_start(spark, catalog, monitoring_schema, pipeline_run_id,
                                       bundle_name, job_name, job_run_id, monitoring_task_key,
                                       plan_name, run_month, logger)
monitoring_context = {
    "catalog": catalog, "monitoring_schema": monitoring_schema, "pipeline_run_id": pipeline_run_id,
    "bundle_name": bundle_name, "job_name": job_name, "job_run_id": job_run_id,
    "task_key": monitoring_task_key, "plan_name": plan_name, "run_month": run_month, "logger": logger,
}

start_time = time.time()
try:
    # Load config
    config_path = Path("../../../config/environments") / env / "values.yaml"
    config = get_config_yaml(str(config_path))

    # Resolve the env-specific volume that holds the reference-data CSVs.
    # The CSVs are no longer stored in the repo (src/sql/data/); they live in a
    # Unity Catalog volume whose path is templated on {env} in
    # ma_ra_model_constant.yaml (reference_data_volume_path key).
    volume_config_path = Path("../../../config/constants/ma_ra_model_constant.yaml")
    volume_config = get_config_yaml(str(volume_config_path))
    if not volume_config or "reference_data_volume_path" not in volume_config:
        raise ValueError(
            f"'reference_data_volume_path' not found in {volume_config_path}. "
            "Cannot resolve the reference-data volume."
        )
    ref_data_folder = Path(volume_config["reference_data_volume_path"].format(env=env))

    # Folder containing CSV files (on a Databricks volume, /Volumes/... is a
    # FUSE mount so pathlib.glob and pandas read it as a local path).
    if not ref_data_folder.is_dir():
        raise ValueError(
            f"Reference-data volume folder does not exist: {ref_data_folder}. "
            "Ensure the volume is created and populated before loading."
        )
    ref_data_files = [f for f in ref_data_folder.glob("*.csv")]
    if not ref_data_files:
        raise ValueError(
            f"No CSV files found in reference-data volume: {ref_data_folder}."
        )

    # Parse tables list - handle if variable doesn't exist
    logger.info(f"--------------------------------Loading tables: {tables_list}")
    try:
        requested_tables = [t.strip() for t in tables_list.split(",") if t.strip()] \
            if 'tables_list' in locals() and tables_list else []
    except NameError:
        requested_tables = []

    process_all = not requested_tables  # If no tables specified, process all

    # Passes to run this execution: (schema_widget_value, ref_schema_suffix)
    passes = []
    if target in ("MA", "BOTH"):
        passes.append(("MA", "ma_reference"))
    if target in ("MA_DASHBOARD", "BOTH"):
        passes.append(("MA_DASHBOARD", "ma_dashboard_reference"))

    if requested_tables:
        available_csv_names = {f.stem for f in ref_data_files}
        missing = [t for t in requested_tables if t not in available_csv_names]
        if missing:
            raise ValueError(
                f"Requested tables have no matching CSV files in the data "
                f"folder: {missing}. Available CSVs: {sorted(available_csv_names)}"
            )
        eligible_names = set()
        if target in ("MA", "BOTH"):
            eligible_names |= {n for n in available_csv_names
                               if n not in MA_DASHBOARD_REFERENCE_TABLE_NAMES}
        if target in ("MA_DASHBOARD", "BOTH"):
            eligible_names |= {n for n in available_csv_names
                               if n in MA_DASHBOARD_REFERENCE_TABLE_NAMES}
        ineligible = [t for t in requested_tables if t not in eligible_names]
        if ineligible:
            raise ValueError(
                f"Requested tables {ineligible} do not belong to target='{target}'. "
                "Set load_reference_data_reference_schema to BOTH, or to the "
                "matching target (MA / MA_DASHBOARD)."
            )

    logger.info("=" * 80)
    logger.info("REFERENCE DATA LOADING SUMMARY")
    logger.info("=" * 80)
    logger.info(f"Environment: {env}")
    logger.info(f"Catalog: {config['catalog']}")
    logger.info(f"Target: {target} -> passes: {[p[0] for p in passes]}")
    logger.info(f"Monitoring schema (GE rule tables, rides with MA pass): {monitoring_schema}")
    logger.info(f"CSV Folder: {ref_data_folder}")
    logger.info(f"Total CSV files found: {len(ref_data_files)}")
    logger.info(f"Tables requested: {requested_tables if requested_tables else 'ALL'}")
    logger.info("=" * 80)

    load_summary = {}
    for pass_target, ref_schema in passes:
        # Each pass only touches its own disjoint table set: MA_DASHBOARD gets
        # exactly MA_DASHBOARD_REFERENCE_TABLE_NAMES; MA gets everything else
        # (minus MA_DASHBOARD's set) plus the GE monitoring tables. When
        # specific tables are requested, that request is intersected with the
        # pass's table set so a MA-only table isn't attempted against
        # ma_dashboard_reference (and vice versa).
        if pass_target == "MA_DASHBOARD":
            pass_all_names = {f.stem for f in ref_data_files if f.stem in MA_DASHBOARD_REFERENCE_TABLE_NAMES}
        else:
            pass_all_names = {f.stem for f in ref_data_files if f.stem not in MA_DASHBOARD_REFERENCE_TABLE_NAMES}

        if process_all:
            pass_tables = []
            pass_process_all = True
            pass_files = [f for f in ref_data_files if f.stem in pass_all_names]
        else:
            pass_tables = [t for t in requested_tables if t in pass_all_names]
            pass_process_all = False
            pass_files = [f for f in ref_data_files if f.stem in pass_all_names]
            if not pass_tables:
                logger.info(f"Skipping {pass_target} pass: none of the requested tables belong to it.")
                continue

        if not pass_files:
            logger.info(f"Skipping {pass_target} pass: no CSV files belong to it.")
            continue

        logger.info(f"--- {pass_target} pass: schema={ref_schema}, tables={pass_tables if pass_tables else 'ALL'} ---")
        pass_summary = load_ref_data(
            spark, pass_files, pass_tables, config['catalog'], ref_schema, pass_process_all,
        )
        load_summary.update(pass_summary)

    # Fail if any tables had errors
    failed_tables = [t for t, result in load_summary.items() if result.get("status") == "FAILED"]
    if failed_tables:
        raise Exception(f"Failed to load tables: {failed_tables}")

    log_task_end(spark, catalog, monitoring_schema, pipeline_run_id, bundle_name, job_name, job_run_id,
                 monitoring_task_key, plan_name, run_month,
                 monitoring_start_time, status="SUCCESS", obj_count=len(load_summary), obj_type="TABLE",
                 logger=logger)

except Exception as e:
    logger.error(f"Unexpected error occurred: {str(e)}")
    log_task_end(spark, catalog, monitoring_schema, pipeline_run_id, bundle_name, job_name, job_run_id,
                 monitoring_task_key, plan_name, run_month,
                 monitoring_start_time, status="FAILED", error_message=str(e), logger=logger)
    raise Exception(f"Failed to load reference data: {str(e)}") from e

finally:
    end_time = time.time()
    duration = round(end_time - start_time, 2)
    logger.info(f"Reference data loading completed in {duration} seconds.")

