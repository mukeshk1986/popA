-- Risk Provider Data Standardization SQL
-- Transforms provider-based risk data from multiple source systems
-- Consolidates and standardizes provider information across all source systems

WITH source_providers AS (
    SELECT DISTINCT
        TRIM(HOME_PLAN_ID_CD) AS HOME_PLAN_ID_CD,
        TRIM(COALESCE(BILL_PROV_ID_CD, '')) AS PROV_ID_CD,
        CURRENT_TIMESTAMP AS LOAD_DATE
    FROM ${catalog}.${schema_ingestion}.STAGE_FACILITY_HEADER
    WHERE TRIM(COALESCE(BILL_PROV_ID_CD, '')) != '' -- Exclude empty providers
)
MERGE INTO ${catalog}.${gap_schema_transformation}.RISK_PROV target
USING source_providers AS source
ON target.HOME_PLAN_ID_CD = source.HOME_PLAN_ID_CD
    AND target.PROV_ID_CD = source.PROV_ID_CD
WHEN NOT MATCHED THEN
    INSERT (HOME_PLAN_ID_CD, PROV_ID_CD, CREATED_DATE, CREATED_BY, UPDATED_DATE, UPDATED_BY)
    VALUES (source.HOME_PLAN_ID_CD, source.PROV_ID_CD, CURRENT_TIMESTAMP(), ${CURRENT_USER}, CURRENT_TIMESTAMP(), ${CURRENT_USER});

WITH source_providers AS (
    SELECT DISTINCT
        TRIM(HOME_PLAN_ID_CD) AS HOME_PLAN_ID_CD,
        TRIM(COALESCE(RNDRNG_PROV_ID_CD, '')) AS PROV_ID_CD,
        CURRENT_TIMESTAMP AS LOAD_DATE
    FROM ${catalog}.${schema_ingestion}.STAGE_PROFESSIONAL
    WHERE TRIM(COALESCE(RNDRNG_PROV_ID_CD, '')) != '' -- Exclude empty providers
)
MERGE INTO ${catalog}.${gap_schema_transformation}.RISK_PROV target
USING source_providers AS source
ON target.HOME_PLAN_ID_CD = source.HOME_PLAN_ID_CD
    AND target.PROV_ID_CD = source.PROV_ID_CD
WHEN NOT MATCHED THEN
    INSERT (HOME_PLAN_ID_CD, PROV_ID_CD, CREATED_DATE, CREATED_BY, UPDATED_DATE, UPDATED_BY)
    VALUES (source.HOME_PLAN_ID_CD, source.PROV_ID_CD, CURRENT_TIMESTAMP(), ${CURRENT_USER}, CURRENT_TIMESTAMP(), ${CURRENT_USER});

WITH source_providers AS (
    SELECT DISTINCT
        TRIM(HOME_PLAN_ID_CD) AS HOME_PLAN_ID_CD,
        TRIM(COALESCE(ORDERING_PROV_ID, '')) AS PROV_ID_CD,
        CURRENT_TIMESTAMP AS LOAD_DATE
    FROM ${catalog}.${schema_ingestion}.STAGE_LAB
    WHERE TRIM(COALESCE(ORDERING_PROV_ID, '')) != '' -- Exclude empty providers
)
MERGE INTO ${catalog}.${gap_schema_transformation}.RISK_PROV target
USING source_providers AS source
ON target.HOME_PLAN_ID_CD = source.HOME_PLAN_ID_CD
    AND target.PROV_ID_CD = source.PROV_ID_CD
WHEN NOT MATCHED THEN
    INSERT (HOME_PLAN_ID_CD, PROV_ID_CD, CREATED_DATE, CREATED_BY, UPDATED_DATE, UPDATED_BY)
    VALUES (source.HOME_PLAN_ID_CD, source.PROV_ID_CD, CURRENT_TIMESTAMP(), ${CURRENT_USER}, CURRENT_TIMESTAMP(), ${CURRENT_USER});

WITH source_providers AS (
    SELECT DISTINCT
        TRIM(HOME_PLAN_ID_CD) AS HOME_PLAN_ID_CD,
        TRIM(COALESCE(EVENT_PROV_ID_CD, '')) AS PROV_ID_CD,
        CURRENT_TIMESTAMP AS LOAD_DATE
    FROM ${catalog}.${schema_ingestion}.STAGE_QUALITY_EVENTS
    WHERE TRIM(COALESCE(EVENT_PROV_ID_CD, '')) != '' -- Exclude empty providers
)
MERGE INTO ${catalog}.${gap_schema_transformation}.RISK_PROV target
USING source_providers AS source
ON target.HOME_PLAN_ID_CD = source.HOME_PLAN_ID_CD
    AND target.PROV_ID_CD = source.PROV_ID_CD
WHEN NOT MATCHED THEN
    INSERT (HOME_PLAN_ID_CD, PROV_ID_CD, CREATED_DATE, CREATED_BY, UPDATED_DATE, UPDATED_BY)
    VALUES (source.HOME_PLAN_ID_CD, source.PROV_ID_CD, CURRENT_TIMESTAMP(), ${CURRENT_USER}, CURRENT_TIMESTAMP(), ${CURRENT_USER});

-- BILL_PROV_ID_CD
WITH source_bill_providers AS (
    SELECT DISTINCT
        TRIM(HOME_PLAN_ID_CD) AS HOME_PLAN_ID_CD,
        TRIM(BILL_PROV_ID_CD) AS PROV_ID_CD,
        CURRENT_TIMESTAMP AS LOAD_DATE
    FROM ${catalog}.${schema_ingestion}.STAGE_PHARMACY
    WHERE TRIM(BILL_PROV_ID_CD) != '' -- Exclude empty providers
)
MERGE INTO ${catalog}.${gap_schema_transformation}.RISK_PROV AS target
USING source_bill_providers AS source
ON target.HOME_PLAN_ID_CD = source.HOME_PLAN_ID_CD
    AND target.PROV_ID_CD = source.PROV_ID_CD
WHEN NOT MATCHED THEN
    INSERT (HOME_PLAN_ID_CD, PROV_ID_CD, CREATED_DATE, CREATED_BY, UPDATED_DATE, UPDATED_BY)
    VALUES (source.HOME_PLAN_ID_CD, source.PROV_ID_CD, CURRENT_TIMESTAMP(), ${CURRENT_USER}, CURRENT_TIMESTAMP(), ${CURRENT_USER});

WITH source_prescriber_providers AS (
    SELECT DISTINCT
        TRIM(HOME_PLAN_ID_CD) AS HOME_PLAN_ID_CD,
        TRIM(COALESCE(PRSCRB_PROV_ID_CD, '')) AS PROV_ID_CD,
        CURRENT_TIMESTAMP AS LOAD_DATE
    FROM ${catalog}.${schema_ingestion}.STAGE_PHARMACY
    WHERE TRIM(COALESCE(PRSCRB_PROV_ID_CD, '')) != '' -- Exclude empty providers
)
MERGE INTO ${catalog}.${gap_schema_transformation}.RISK_PROV AS target
USING source_prescriber_providers AS source
ON target.HOME_PLAN_ID_CD = source.HOME_PLAN_ID_CD
    AND target.PROV_ID_CD = source.PROV_ID_CD
WHEN NOT MATCHED THEN
    INSERT (HOME_PLAN_ID_CD, PROV_ID_CD, CREATED_DATE, CREATED_BY, UPDATED_DATE, UPDATED_BY)
    VALUES (source.HOME_PLAN_ID_CD, source.PROV_ID_CD, CURRENT_TIMESTAMP(), ${CURRENT_USER}, CURRENT_TIMESTAMP(), ${CURRENT_USER});

WITH source_pharmacy_providers AS (
    SELECT DISTINCT
        TRIM(HOME_PLAN_ID_CD) AS HOME_PLAN_ID_CD,
        TRIM(COALESCE(PHARMACY_ID, '')) AS PROV_ID_CD,
        CURRENT_TIMESTAMP AS LOAD_DATE
    FROM ${catalog}.${schema_ingestion}.STAGE_PHARMACY
    WHERE TRIM(COALESCE(PHARMACY_ID, '')) != '' -- Exclude empty providers
)
MERGE INTO ${catalog}.${gap_schema_transformation}.RISK_PROV AS target
USING source_pharmacy_providers AS source
ON target.HOME_PLAN_ID_CD = source.HOME_PLAN_ID_CD
    AND target.PROV_ID_CD = source.PROV_ID_CD
WHEN NOT MATCHED THEN
    INSERT (HOME_PLAN_ID_CD, PROV_ID_CD, CREATED_DATE, CREATED_BY, UPDATED_DATE, UPDATED_BY)
    VALUES (source.HOME_PLAN_ID_CD, source.PROV_ID_CD, CURRENT_TIMESTAMP(), ${CURRENT_USER}, CURRENT_TIMESTAMP(), ${CURRENT_USER});

-- Rendering providers on facility claims
WITH source_providers AS (
    SELECT DISTINCT
        TRIM(HOME_PLAN_ID_CD) AS HOME_PLAN_ID_CD,
        TRIM(COALESCE(RNDRNG_PROV_ID_CD, '')) AS PROV_ID_CD,
        CURRENT_TIMESTAMP AS LOAD_DATE
    FROM ${catalog}.${schema_ingestion}.STAGE_FACILITY_HEADER
    WHERE TRIM(COALESCE(RNDRNG_PROV_ID_CD, '')) != '' -- Exclude empty providers
)
MERGE INTO ${catalog}.${gap_schema_transformation}.RISK_PROV AS target
USING source_providers AS source
ON target.HOME_PLAN_ID_CD = source.HOME_PLAN_ID_CD
    AND target.PROV_ID_CD = source.PROV_ID_CD
WHEN NOT MATCHED THEN
    INSERT (HOME_PLAN_ID_CD, PROV_ID_CD, CREATED_DATE, CREATED_BY, UPDATED_DATE, UPDATED_BY)
    VALUES (source.HOME_PLAN_ID_CD, source.PROV_ID_CD, CURRENT_TIMESTAMP(), ${CURRENT_USER}, CURRENT_TIMESTAMP(), ${CURRENT_USER});

-- Billing providers on professional claims
WITH source_providers AS (
    SELECT DISTINCT
        TRIM(HOME_PLAN_ID_CD) AS HOME_PLAN_ID_CD,
        TRIM(COALESCE(BILL_PROV_ID_CD, '')) AS PROV_ID_CD,
        CURRENT_TIMESTAMP AS LOAD_DATE
    FROM ${catalog}.${schema_ingestion}.STAGE_PROFESSIONAL
    WHERE TRIM(COALESCE(BILL_PROV_ID_CD, '')) != '' -- Exclude empty providers
)
MERGE INTO ${catalog}.${gap_schema_transformation}.RISK_PROV AS target
USING source_providers AS source
ON target.HOME_PLAN_ID_CD = source.HOME_PLAN_ID_CD
    AND target.PROV_ID_CD = source.PROV_ID_CD
WHEN NOT MATCHED THEN
    INSERT (HOME_PLAN_ID_CD, PROV_ID_CD, CREATED_DATE, CREATED_BY, UPDATED_DATE, UPDATED_BY)
    VALUES (source.HOME_PLAN_ID_CD, source.PROV_ID_CD, CURRENT_TIMESTAMP(), ${CURRENT_USER}, CURRENT_TIMESTAMP(), ${CURRENT_USER});

-- Providers in the provider file
WITH source_providers AS (
    SELECT DISTINCT
        TRIM(HOME_PLAN_ID_CD) AS HOME_PLAN_ID_CD,
        TRIM(COALESCE(PROVIDER_ID, '')) AS PROV_ID_CD,
        CURRENT_TIMESTAMP AS LOAD_DATE
    FROM ${catalog}.${schema_ingestion}.STAGE_PROVIDER
    WHERE TRIM(COALESCE(PROVIDER_ID, '')) != '' -- Exclude empty providers
)
MERGE INTO ${catalog}.${gap_schema_transformation}.RISK_PROV AS target
USING source_providers AS source
ON target.HOME_PLAN_ID_CD = source.HOME_PLAN_ID_CD
    AND target.PROV_ID_CD = source.PROV_ID_CD
WHEN NOT MATCHED THEN
    INSERT (HOME_PLAN_ID_CD, PROV_ID_CD, CREATED_DATE, CREATED_BY, UPDATED_DATE, UPDATED_BY)
    VALUES (source.HOME_PLAN_ID_CD, source.PROV_ID_CD, CURRENT_TIMESTAMP(), ${CURRENT_USER}, CURRENT_TIMESTAMP(), ${CURRENT_USER});

-- Billing providers in the location file
WITH source_providers AS (
    SELECT DISTINCT
        TRIM(HOME_PLAN_ID_CD) AS HOME_PLAN_ID_CD,
        TRIM(COALESCE(BILL_PROV_ID, '')) AS PROV_ID_CD,
        CURRENT_TIMESTAMP AS LOAD_DATE
    FROM ${catalog}.${schema_ingestion}.STAGE_LOCATION
    WHERE TRIM(COALESCE(BILL_PROV_ID, '')) != '' -- Exclude empty providers
)
MERGE INTO ${catalog}.${gap_schema_transformation}.RISK_PROV AS target
USING source_providers AS source
ON target.HOME_PLAN_ID_CD = source.HOME_PLAN_ID_CD
    AND target.PROV_ID_CD = source.PROV_ID_CD
WHEN NOT MATCHED THEN
    INSERT (HOME_PLAN_ID_CD, PROV_ID_CD, CREATED_DATE, CREATED_BY, UPDATED_DATE, UPDATED_BY)
    VALUES (source.HOME_PLAN_ID_CD, source.PROV_ID_CD, CURRENT_TIMESTAMP(), ${CURRENT_USER}, CURRENT_TIMESTAMP(), ${CURRENT_USER});
