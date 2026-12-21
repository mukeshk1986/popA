"""MA model input rules used by the ma_model_input_data notebook."""

from pyspark.sql import DataFrame
from pyspark.sql.functions import col, expr, lit, lower, trim, when

from src.spark.helpers.logger_util import get_logger

logger = get_logger()


def create_risk_member_df(member: DataFrame, member_enrollment: DataFrame, supplemental_mmr: DataFrame,
                          plan_name: str, config: dict) -> DataFrame:
    """
    Joins member, member_enrollment, and supplemental_mmr DataFrames to create a risk member DataFrame.

    Args:
        member (DataFrame): DataFrame containing member information.
        member_enrollment (DataFrame): DataFrame containing member enrollment information.
        supplemental_mmr (DataFrame): DataFrame containing supplemental MMR information.
        plan_name (str): Plan name stored on every row.
        config (dict): Configuration dictionary containing column selections (expects "RISK_MEMBER_COLUMNS" key).

    Returns:
        DataFrame: Transformed and deduplicated DataFrame with risk member information.

    Raises:
        Exception: If any error occurs during DataFrame transformations or joins.
    """
    try:
        dual_status = trim(col("MEDICAID_DUAL_STATUS_CODE"))

        supplemental_mmr = (
            supplemental_mmr
            .withColumn("CSNP_STATUS", when(lower(col("MODEL_SEGMENT_PART_C")) == "se", "Y").otherwise("N"))
            .withColumn("INSTITUTIONAL_STATUS_PART_D",
                        when(lower(col("INSTITUTIONAL_STATUS_PART_D")).isin("a", "d"), "Y").otherwise("N"))
            .withColumn("INSTITUTIONAL_STATUS_PART_C",
                        when(lower(col("INSTITUTIONAL_STATUS_PART_C")) == "y", "Y").otherwise("N"))
            .withColumn("ESRD_STATUS", when(lower(col("ESRD_STATUS")) == "y", "Y").otherwise("N"))
            # 0 = not Medicaid, 1 = partial dual, 2 = full dual, NULL = unknown (99, blank or anything else)
            .withColumn("MEDICAID_STATUS",
                        when(dual_status.isin("09", "10", "00"), 0)
                        .when(dual_status.isin("01", "03", "05", "06"), 1)
                        .when(dual_status.isin("02", "04", "08"), 2)
                        .otherwise(None))
            # Y and N are both new enrollees (with / without Medicaid), blank is not a new enrollee
            .withColumn("MEDICARE_NEWENROLLEE_STATUS",
                        when(lower(trim(col("MEDICARE_NEWENROLLEE_STATUS"))).isin("y", "n"), "Y").otherwise("N"))
            .drop("SOURCE_LOAD_MONTH", "PLAN_NAME")
        )

        # SEG3_ID holds the payment year. try_cast gives NULL instead of failing when it isn't a number
        member_with_enrollment = (
            member.join(member_enrollment, ["MEMB_ID_CD", "HOME_PLAN_ID_CD"], "inner")
            .withColumn("SEG3_YEAR", expr("try_cast(SEG3_ID AS INT)"))
        )

        risk_member = (
            member_with_enrollment
            .join(
                supplemental_mmr,
                (col("DEID_MEM_ID") == col("BENEFICIARY_ID")) & (col("SEG3_YEAR") == col("PAYMENT_YEAR")),
                "left"
            )
            .withColumnRenamed("ISSUER_ID", "ISSUER_CONTRACT_ID")
            .withColumn("MEDICAID_STATUS", col("MEDICAID_STATUS").cast("bigint"))
            .withColumn("PLAN_NAME", lit(plan_name))
            .withColumnRenamed("MEMBER_BID", "RISK_MEMBER_ID")
            .withColumn("RISK_MODEL", lit(""))
            .withColumn("TIME_PERIOD", lit(None).cast("int"))  # set by the notebook
            .select(config["RISK_MEMBER_COLUMNS"])
            .dropDuplicates()
        )
        return risk_member

    except Exception as e:
        logger.error(f"Error creating risk_member DataFrame: {e}")
        raise Exception(f"Failed to create risk_member DataFrame: {e}") from e
