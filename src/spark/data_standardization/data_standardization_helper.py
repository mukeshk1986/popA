from src.spark.helpers.logger_util import get_logger
from src.spark.data_standardization.data_ingestion_loader import execute_sql_script

logger = get_logger()


def execute_transformation_script(
    script_name: str,
    historical_flag: str,
    catalog: str,
    schema_ingestion: str,
    gap_schema_transformation: str,
    replacements: dict,
    sql_directory: str,
    spark,
) -> None:
    """Execute transformation script with appropriate source based on historical flag.

    Args:
        script_name: Name of the SQL script to execute
        historical_flag: 'Y' for full historical load, 'N' for incremental
        catalog: Databricks catalog name
        schema_ingestion: Ingestion schema name
        gap_schema_transformation: Transformation schema name
        replacements: Dictionary of placeholder replacements for the SQL script
        sql_directory: Path to SQL scripts directory
        spark: SparkSession object
    """
    try:
        logger.info(f"Executing script: {script_name}")
        year_month = replacements["${CURRENT_YEAR}"] + "_" + replacements["${CURRENT_MONTH}"]

        if script_name.lower() == "mmr" and historical_flag == "Y":
            replacements["${Source}"] = f" {catalog}.{schema_ingestion}.stage_mmr "

        elif script_name.lower() == "medicare_mao" and historical_flag == "Y":
            replacements["${Source}"] = f" {catalog}.{schema_ingestion}.stage_medicare_mao "

        elif script_name.lower() == "medicare_mao" and historical_flag == "N":
            replacements["${Source}"] = (
                f" SELECT * FROM {catalog}.{schema_ingestion}.stage_medicare_mao "
                f"WHERE SOURCE_LOAD_MONTH = '{year_month}' "
            )

        elif script_name.lower() == "mmr" and historical_flag == "N":
            replacements["${Source}"] = f"""
                SELECT s.*
                FROM {catalog}.{schema_ingestion}.stage_mmr s
                LEFT ANTI JOIN {catalog}.{gap_schema_transformation}.mmr t
                ON s.CONTRACT_NUMBER = t.CONTRACT_NUMBER
                AND s.RUN_DATE = t.RUN_DATE
                AND s.PAYMENT_DATE = t.PAYMENT_DATE
                AND s.SOURCE_LOAD_MONTH = t.SOURCE_LOAD_MONTH
            """

        else:
            logger.info(f" {script_name} In Else Block")

        # execute_sql_script returns False (does not raise) when the file is missing
        if not execute_sql_script(script_name, sql_directory, replacements, spark):
            raise FileNotFoundError(f"{script_name}.sql not found in {sql_directory}")
        logger.info(f"Successfully executed: {script_name}")
    except Exception as e:
        error_msg = f"Error executing script {script_name}: {str(e)}"
        logger.error(error_msg, exc_info=True)
        raise Exception(f"Failed to execute_transformation_script: {e}")


def verify_member_id_populated(
    catalog: str,
    schema_ingestion: str,
    gap_schema_transformation: str,
    year_month: str,
    spark,
) -> None:
    """Raise if any staged member for the month has no valid BID in member_id.

    Stops the run before member.sql can load MEMBER_BID = 0.

    Args:
        catalog: Databricks catalog name
        schema_ingestion: Ingestion schema name
        gap_schema_transformation: Transformation schema name
        year_month: Source load month in YYYY_MM format
        spark: SparkSession object
    """
    row = spark.sql(f"""
        SELECT COUNT(*) AS total, COUNT_IF(mi.person_id IS NULL) AS missing
        FROM (
            SELECT DISTINCT
                TRIM(home_plan_id_cd) AS home_plan_id_cd,
                TRIM(memb_id_cd) AS memb_id_cd,
                TRIM(person_id_cd) AS person_id_cd
            FROM {catalog}.{schema_ingestion}.stage_member
            WHERE source_load_month = '{year_month}'
        ) s
        LEFT JOIN (
            SELECT DISTINCT home_plan_id_cd, member_id_cd, person_id
            FROM {catalog}.{gap_schema_transformation}.member_id
            WHERE bid > 0
        ) mi
            ON mi.home_plan_id_cd = s.home_plan_id_cd
            AND mi.member_id_cd = s.memb_id_cd
            AND mi.person_id = s.person_id_cd
    """).collect()[0]

    if row["total"] == 0:
        logger.warning(f"No stage_member rows found for SOURCE_LOAD_MONTH = {year_month}")
    elif row["missing"] > 0:
        raise ValueError(
            f"{row['missing']} of {row['total']} members for {year_month} have no valid BID in "
            f"{catalog}.{gap_schema_transformation}.member_id (check for rows with BID 0 or NULL)"
        )
    else:
        logger.info(f"member_id check passed: all {row['total']} members have a BID")
