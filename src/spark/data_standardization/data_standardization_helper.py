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

        execute_sql_script(script_name, sql_directory, replacements, spark)
        logger.info(f"Successfully executed: {script_name}")
    except Exception as e:
        error_msg = f"Error executing script {script_name}: {str(e)}"
        logger.error(error_msg, exc_info=True)
        raise Exception(f"Failed to execute_transformation_script: {e}")
