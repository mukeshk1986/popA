-- Designated Primary Provider SQL
-- Data standardization for designated primary provider information
-- Transforms provider designation and primary assignment data
-- Must run after member_id.sql and risk_prov.sql, which supply MEMBER_BID and PROVIDER_BID

MERGE INTO ${catalog}.${gap_schema_transformation}.DESIGNATED_PRIMARY_PROVIDER AS TARGET
USING (
	SELECT *
	FROM (
		SELECT
			TRIM(stage.HOME_PLAN_ID_CD) AS HOME_PLAN_ID_CD,
			COALESCE(risk.BID, 0) AS MEMBER_BID,
			TRIM(stage.MEMB_ID_CD) AS MEMB_ID_CD,
			TRIM(riskp.PROVIDER_BID) AS PROVIDER_BID,
			TRIM(stage.PROV_ID) AS PROV_ID,
			CASE
				WHEN TRIM(stage.START_DATE) RLIKE '^[0-9]{8}$'
					THEN to_date(TRIM(stage.START_DATE), 'yyyyMMdd')
				WHEN TRIM(stage.START_DATE) RLIKE '^[0-9]{4}-[0-9]{2}-[0-9]{2}$'
					THEN to_date(TRIM(stage.START_DATE), 'yyyy-MM-dd')
				WHEN TRIM(stage.START_DATE) RLIKE '^[0-9]{1,2}/[0-9]{1,2}/[0-9]{4}$'
					THEN to_date(TRIM(stage.START_DATE), 'M/d/yyyy')
				ELSE NULL
			END AS START_DATE,
			CASE
				WHEN TRIM(stage.END_DATE) RLIKE '^[0-9]{8}$'
					THEN to_date(TRIM(stage.END_DATE), 'yyyyMMdd')
				WHEN TRIM(stage.END_DATE) RLIKE '^[0-9]{4}-[0-9]{2}-[0-9]{2}$'
					THEN to_date(TRIM(stage.END_DATE), 'yyyy-MM-dd')
				WHEN TRIM(stage.END_DATE) RLIKE '^[0-9]{1,2}/[0-9]{1,2}/[0-9]{4}$'
					THEN to_date(TRIM(stage.END_DATE), 'M/d/yyyy')
				ELSE NULL
			END AS END_DATE,
			COALESCE(TRIM(stage.PROV_ARRANGEMENT_PROGRAM_ID), '') AS PROV_ARRANGEMENT_PROGRAM_ID,
			TRIM(stage.SEG1_ID) AS SEG1_ID,
			TRIM(stage.SEG2_ID) AS SEG2_ID,
			TRIM(stage.SOURCE_LOAD_MONTH) AS SOURCE_LOAD_MONTH,
			ROW_NUMBER() OVER (
				PARTITION BY
					TRIM(stage.HOME_PLAN_ID_CD),
					TRIM(stage.MEMB_ID_CD),
					TRIM(riskp.PROVIDER_BID),
					CASE
						WHEN TRIM(stage.START_DATE) RLIKE '^[0-9]{8}$'
							THEN to_date(TRIM(stage.START_DATE), 'yyyyMMdd')
						WHEN TRIM(stage.START_DATE) RLIKE '^[0-9]{4}-[0-9]{2}-[0-9]{2}$'
							THEN to_date(TRIM(stage.START_DATE), 'yyyy-MM-dd')
						WHEN TRIM(stage.START_DATE) RLIKE '^[0-9]{1,2}/[0-9]{1,2}/[0-9]{4}$'
							THEN to_date(TRIM(stage.START_DATE), 'M/d/yyyy')
						ELSE NULL
					END
				ORDER BY COALESCE(stage.UPDATED_DATE, stage.CREATED_DATE, CURRENT_TIMESTAMP()) DESC
			) AS rn
		FROM (
			SELECT *
			FROM ${catalog}.${schema_ingestion}.STAGE_DESIGNATED_PROVIDER
			WHERE SOURCE_LOAD_MONTH = ${SOURCE_LOAD_MONTH}
		) stage
		JOIN ${catalog}.${gap_schema_transformation}.RISK_PROV AS riskp
			ON riskp.HOME_PLAN_ID_CD = stage.HOME_PLAN_ID_CD
			AND riskp.PROV_ID_CD = stage.PROV_ID
		LEFT JOIN ${catalog}.${gap_schema_transformation}.MEMBER_ID AS risk
			ON risk.HOME_PLAN_ID_CD = stage.HOME_PLAN_ID_CD
			AND risk.MEMBER_ID_CD = stage.MEMB_ID_CD
	) filtered
	WHERE rn = 1
) AS SOURCE
ON SOURCE.HOME_PLAN_ID_CD = TARGET.HOME_PLAN_ID_CD
	AND SOURCE.MEMB_ID_CD = TARGET.MEMB_ID_CD
	AND SOURCE.PROVIDER_BID = TARGET.PROVIDER_BID
	AND CASE
		WHEN SOURCE.START_DATE RLIKE '^[0-9]{8}$'
			THEN to_date(SOURCE.START_DATE, 'yyyyMMdd')
		WHEN SOURCE.START_DATE RLIKE '^[0-9]{4}-[0-9]{2}-[0-9]{2}$'
			THEN to_date(SOURCE.START_DATE, 'yyyy-MM-dd')
		WHEN SOURCE.START_DATE RLIKE '^[0-9]{1,2}/[0-9]{1,2}/[0-9]{4}$'
			THEN to_date(SOURCE.START_DATE, 'M/d/yyyy')
		ELSE NULL
	END = TARGET.START_DATE
WHEN MATCHED THEN
	UPDATE SET
		TARGET.MEMBER_BID = SOURCE.MEMBER_BID,
		TARGET.PROV_ID = SOURCE.PROV_ID,
		TARGET.END_DATE = SOURCE.END_DATE,
		TARGET.PROV_ARRANGEMENT_PROGRAM_ID = SOURCE.PROV_ARRANGEMENT_PROGRAM_ID,
		TARGET.SEG1_ID = SOURCE.SEG1_ID,
		TARGET.SEG2_ID = SOURCE.SEG2_ID,
		TARGET.LOAD_DATE = current_timestamp(),
		TARGET.updated_date = CURRENT_TIMESTAMP,
		TARGET.updated_by = ${CURRENT_USER}
WHEN NOT MATCHED THEN
	INSERT (
		HOME_PLAN_ID_CD,
		MEMBER_BID,
		MEMB_ID_CD,
		PROVIDER_BID,
		PROV_ID,
		START_DATE,
		END_DATE,
		PROV_ARRANGEMENT_PROGRAM_ID,
		SEG1_ID,
		SEG2_ID,
		LOAD_DATE,
		SOURCE_LOAD_MONTH,
		created_date,
		created_by
	)
	VALUES (
		SOURCE.HOME_PLAN_ID_CD,
		SOURCE.MEMBER_BID,
		SOURCE.MEMB_ID_CD,
		SOURCE.PROVIDER_BID,
		SOURCE.PROV_ID,
		SOURCE.START_DATE,
		SOURCE.END_DATE,
		SOURCE.PROV_ARRANGEMENT_PROGRAM_ID,
		SOURCE.SEG1_ID,
		SOURCE.SEG2_ID,
		current_timestamp(),
		SOURCE.SOURCE_LOAD_MONTH,
		CURRENT_TIMESTAMP,
		${CURRENT_USER}
	);
