"""Qualifying claims transformations used by the qualifying_claims notebook."""

from src.spark.helpers.logger_util import get_logger
from pyspark.sql import DataFrame, functions as F
from pyspark.sql.functions import col, when, lit
from pyspark.sql import Window

logging = get_logger()


def join_facility_and_enrollment(facility_df: DataFrame, member_enrollment: DataFrame) -> DataFrame:
    """
    Joins facility claims to member enrollment on MEMBER_BID.
    Returns the joined DataFrame or logs an error if the join fails.
    """
    try:
        joined_df = facility_df.join(
            member_enrollment.select("MEMBER_BID", "COVRG_BEGIN_DT", "COVRG_END_DT"), "MEMBER_BID", "inner"
        )
        return joined_df
    except Exception as e:
        logging.error(f"Error joining facility and detail DataFrames: {e}")
        raise Exception(f"Failed in joining facility and detail DataFrames: {e}")


def filter_outpatient_claims(df: DataFrame) -> DataFrame:
    """
    Applies outpatient filter conditions and flags qualifying claims.
    Returns the DataFrame with a new column 'QUALIFY_CLAIMS'.
    """
    try:
        # As per new requirements these are tp_of_bill_cds (13/02/2026) 12x, 13x, 43x, 71x, 73x, 76x, 77x, 85x
        outpatient_expr = (
            (col("ALLWD_AMT") > 0) &
            (col("CLM_TP_CD") == 2) &
            (col("POP_ID") == "05") &
            # (col("MA_PROV_TYPE").isin("HI","HO","PH")) &
            (col("FIRST_SERV_DT") >= col("COVRG_BEGIN_DT")) &
            (col("LAST_SERV_DT") <= col("COVRG_END_DT")) &
            (col("CLM_PMT_STS_CD") == "P") &
            (
                col("TP_OF_BILL_CD").startswith("12") |
                col("TP_OF_BILL_CD").startswith("13") |
                col("TP_OF_BILL_CD").startswith("43") |
                col("TP_OF_BILL_CD").startswith("71") |
                col("TP_OF_BILL_CD").startswith("73") |
                col("TP_OF_BILL_CD").startswith("76") |
                col("TP_OF_BILL_CD").startswith("77") |
                col("TP_OF_BILL_CD").startswith("85")
            )
        )
        df = df.withColumn("QUALIFY_CLAIMS", when(outpatient_expr, "Y").otherwise("N"))
        return df
    except Exception as e:
        logging.error(f"Error while filtering outpatient claims: {e}")
        raise Exception(f"Failed in filtering outpatient claims: {e}")


def filter_inpatient_claims(df: DataFrame) -> DataFrame:
    """
    Applies inpatient filter conditions and flags qualifying claims.
    Returns the DataFrame with a new column 'QUALIFY_CLAIMS'.
    """
    try:
        inpatient_expr = (
            (col("CLM_TP_CD") == 1) &
            (col("POP_ID") == "05") &
            # (col("MA_PROV_TYPE").isin("HI","HO","PH")) &
            (col("FIRST_SERV_DT") >= col("COVRG_BEGIN_DT")) &
            (col("LAST_SERV_DT") <= col("COVRG_END_DT")) &
            (col("CLM_PMT_STS_CD") == "P") &
            (
                col("TP_OF_BILL_CD").startswith("11") |
                col("TP_OF_BILL_CD").startswith("41")
            )
        )
        df = df.withColumn("QUALIFY_CLAIMS", when(inpatient_expr, "Y").otherwise("N"))
        return df
    except Exception as e:
        logging.error(f"Error while filtering inpatient claims: {e}")
        raise Exception(f"Failed in filtering inpatient claims: {e}")


def process_facility_claims(joined_facility_df: DataFrame, risk_proc_qualify: DataFrame) -> DataFrame:
    """
    Processes outpatient and inpatient facility claims by applying qualification logic,
    joining with procedure eligibility, and adding flags.

    Returns:
        - Combined DataFrame of processed facility claims
    """
    try:
        inpatient_claims = joined_facility_df.filter(col("CLM_TP_CD") == 1)
        outpatient_claims = joined_facility_df.filter(col("CLM_TP_CD") == 2)

        # Step 1: Filter qualified and unqualified outpatient claims
        outpatient_claims_qualified = outpatient_claims.filter(col("QUALIFY_CLAIMS") == "Y")
        outpatient_claims_unqualified = outpatient_claims.filter(col("QUALIFY_CLAIMS") == "N")

        # Step 2: Join qualified outpatient claims with qualifying procedures
        outpatient_claims_qualified_joined_df = outpatient_claims_qualified.alias("claim").join(
            risk_proc_qualify.alias("qual"),
            (col("claim.CPT_AND_HCPCS_CD") == col("qual.CPT_AND_HCPCS_CD")) &
            (col("claim.STMT_THRU_DT").between(col("qual.EFFECTIVE_DATE"), col("qual.EXPIRATION_DATE"))),
            "left"
        ).select("claim.*", "qual.CMS_ELIGIBILITY_FLAG")

        outpatient_claims_qualified_joined_df = outpatient_claims_qualified_joined_df.withColumn(
            "QUALIFY_CLAIMS", when(F.col("CMS_ELIGIBILITY_FLAG").isNotNull(), F.lit("Y")).otherwise(F.lit("N"))
        )

        # Step 5: Combine qualified and unqualified claims
        final_union_df = outpatient_claims_qualified_joined_df \
            .unionByName(outpatient_claims_unqualified.withColumn("CMS_ELIGIBILITY_FLAG", lit(None).cast("string"))) \
            .unionByName(inpatient_claims.withColumn("CMS_ELIGIBILITY_FLAG", lit(None).cast("string")))

        # Window partitioned by FACILITY_BID
        window_spec = Window.partitionBy("FACILITY_BID")

        # Add qualify_status: 'Y' if at least one row in FACILITY_BID group has a match
        final_union_df_latest_status = final_union_df.withColumn(
            "has_match", F.when(F.col("QUALIFY_CLAIMS") == F.lit("Y"), F.lit(1)).otherwise(F.lit(0))
        ).withColumn(
            "QUALIFY_CLAIMS", F.when(F.max("has_match").over(window_spec) > 0, F.lit("Y")).otherwise(F.lit("N"))
        ).drop("has_match")

        # Step 6: Add INVALID_CPT_HCPCS flag
        final_union_df_latest_status = final_union_df_latest_status.withColumn(
            "INVALID_CPT_HCPCS", when(col("CMS_ELIGIBILITY_FLAG").isNull(), lit("Y")).otherwise(lit(""))
        ).drop("CMS_ELIGIBILITY_FLAG")

        return final_union_df_latest_status

    except Exception as e:
        logging.error(f"Error in processing facility claims: {e}")
        raise Exception(f"Failed in processing facility claims: {e}")


def process_profother_claims(profother: DataFrame, member_enrollment: DataFrame,
                             risk_proc_qualify: DataFrame) -> DataFrame:
    """
    Processes professional/other claims by applying qualification logic,
    joining with procedure eligibility, and adding flags.

    Returns:
        - Combined DataFrame of processed profother claims
    """
    try:
        professional_df = profother.join(
            member_enrollment.select("MEMBER_BID", "COVRG_BEGIN_DT", "COVRG_END_DT"), on="MEMBER_BID", how="inner"
        )

        # Step 1: Define filter expression
        profother_filter_expr = (
            (col("CLM_PMT_STS_CD") == "P") &
            (col("POP_ID") == "05") &
            # MA_PROV_TYPE = HI or HO or PH
            # (col("MA_PROV_TYPE").isin("HI","HO","PH")) &
            (col("FIRST_SERV_DT") >= col("COVRG_BEGIN_DT")) &
            (col("LAST_SERV_DT") <= col("COVRG_END_DT"))
        )

        # Step 2: Add QUALIFY_CLAIMS flag
        profother_claims = professional_df.withColumn(
            "QUALIFY_CLAIMS", when(profother_filter_expr, "Y").otherwise("N")
        ).withColumn("CLM_TP_CD", lit("3"))

        # Step 3: Split into qualified and unqualified
        profother_claims_qualified = profother_claims.filter(col("QUALIFY_CLAIMS") == "Y")
        profother_claims_unqualified = profother_claims.filter(col("QUALIFY_CLAIMS") == "N")

        # Step 4: Join qualified claims with risk_proc_qualify
        professional_joined_df = profother_claims_qualified.alias("pfo").join(
            risk_proc_qualify.alias("qual"),
            (col("pfo.CPT_AND_HCPCS_CD") == col("qual.CPT_AND_HCPCS_CD")) &
            (col("pfo.LAST_SERV_DT").between(col("qual.EFFECTIVE_DATE"), col("qual.EXPIRATION_DATE"))),
            "left"
        ).select("pfo.*", "qual.CMS_ELIGIBILITY_FLAG")

        professional_joined_df = professional_joined_df.withColumn(
            "QUALIFY_CLAIMS", when(F.col("CMS_ELIGIBILITY_FLAG").isNotNull(), F.lit("Y")).otherwise(F.lit("N"))
        )

        # Step 5: Combine qualified and unqualified claims
        final_union_df = professional_joined_df.unionByName(
            profother_claims_unqualified.withColumn("CMS_ELIGIBILITY_FLAG", lit(None).cast("string"))
        )

        # Window partitioned by PROFESSIONAL_BID
        window_spec = Window.partitionBy("PROFESSIONAL_BID")

        # Add qualify_status: 'Y' if at least one row in PROFESSIONAL_BID group has a match
        final_union_df_latest_status = final_union_df.withColumn(
            "has_match", F.when(F.col("QUALIFY_CLAIMS") == F.lit("Y"), F.lit(1)).otherwise(F.lit(0))
        ).withColumn(
            "QUALIFY_CLAIMS", F.when(F.max("has_match").over(window_spec) > 0, F.lit("Y")).otherwise(F.lit("N"))
        ).drop("has_match")

        # Step 6: Add INVALID_CPT_HCPCS flag
        final_union_df_latest_status = final_union_df_latest_status.withColumn(
            "INVALID_CPT_HCPCS", when(col("CMS_ELIGIBILITY_FLAG").isNull(), lit("Y")).otherwise(lit(""))
        ).drop("CMS_ELIGIBILITY_FLAG")

        return final_union_df_latest_status

    except Exception as e:
        logging.error(f"Error in processing profother claims: {e}")
        raise Exception(f"Failed in processing profother claims: {e}")
