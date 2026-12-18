import re
import os
from src.spark.helpers.logger_util import get_logger

logger = get_logger()


# Parse table list from widget or config
def get_table_list(tables_list, col_map_config):
    try:
        prerequisite_tables = [table.strip().lower() for table in col_map_config.get("PREREQUISITE_TABLES", [])]
        if tables_list:
            tables = [table.strip().lower() for table in tables_list.split(",")]
        else:
            tables = [table.strip().lower() for table in col_map_config.get("STAGE_LOAD_TABLES", [])]
        return prerequisite_tables + tables
    except Exception as e:
        logger.exception("Error while parsing table list")
        raise ValueError(f"Failed to parse table list: {e}") from e


# Render SQL with replacements
def render_sql(sql_query, replacements):
    try:
        for key, value in replacements.items():
            sql_query = sql_query.replace(key, value)
        return sql_query
    except Exception as e:
        logger.error(f"Error while rendering SQL: {e}")
        raise Exception(f"Failed to render SQL: {e}")


# Execute SQL script from file
def execute_sql_script(script_name, sql_directory, replacements, spark):
    sql_file_path = os.path.join(sql_directory, f"{script_name}.sql")
    logger.info(f"Loading SQL file: {sql_file_path}")
    try:
        with open(sql_file_path, "r") as file:
            sql_query = file.read()

        sql_rendered = render_sql(sql_query, replacements)
        statements = [stmt.strip() for stmt in re.split(r';\s*', sql_rendered) if stmt.strip()]

        for stmt in statements:
            logger.info(f"Executing statement: {stmt}")
            spark.sql(stmt)

        logger.info(f"Executed {script_name}.sql successfully.")
        return True

    except FileNotFoundError:
        logger.error(f"SQL file {script_name}.sql not found.")
        return False
    except Exception as e:
        logger.error(f"Error executing {script_name}.sql: {e}")
        raise Exception(f"Failed to execute {script_name}.sql: {e}")
