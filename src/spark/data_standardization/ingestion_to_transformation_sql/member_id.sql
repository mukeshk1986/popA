-- Member ID Data Standardization SQL
-- Assigns a BID to each new (home_plan_id_cd, person_id) and stores it in member_id
-- Existing persons keep their current BID
-- Must run before member.sql, which reads MEMBER_BID from this table

WITH max_bid AS (
	SELECT
		MAX(bid) AS max_bid_val
	FROM ${catalog}.${gap_schema_transformation}.member_id
),

-- find distinct (home_plan_id_cd, person_id) not already in member_id
new_combos AS (
	SELECT DISTINCT
		trim(m.home_plan_id_cd) AS home_plan_id_cd,
		trim(m.person_id_cd) AS person_id_cd
	FROM (
		SELECT * FROM ${catalog}.${schema_ingestion}.stage_member
		WHERE SOURCE_LOAD_MONTH = ${SOURCE_LOAD_MONTH}
	) m -- performance
	LEFT JOIN ${catalog}.${gap_schema_transformation}.member_id mi
		ON m.home_plan_id_cd = mi.home_plan_id_cd
		AND m.person_id_cd = mi.person_id
	WHERE mi.person_id IS NULL
),

new_bids AS (
	SELECT
		trim(nc.home_plan_id_cd) AS home_plan_id_cd,
		trim(nc.person_id_cd) AS person_id_cd,
		ROW_NUMBER() OVER (
			ORDER BY
				trim(nc.home_plan_id_cd),
				trim(nc.person_id_cd)
		) + mb.max_bid_val AS new_bid
	FROM new_combos nc
	CROSS JOIN max_bid mb
),

final_src AS (
	SELECT DISTINCT
		trim(m.home_plan_id_cd) AS home_plan_id_cd,
		trim(m.memb_id_cd) AS memb_id_cd,
		trim(m.person_id_cd) AS person_id_cd,
		COALESCE(trim(mi.bid), trim(nb.new_bid)) AS bid
	FROM (
		SELECT * FROM ${catalog}.${schema_ingestion}.STAGE_MEMBER
		WHERE SOURCE_LOAD_MONTH = ${SOURCE_LOAD_MONTH}
	) m
	LEFT JOIN ${catalog}.${gap_schema_transformation}.member_id mi
		ON m.home_plan_id_cd = mi.home_plan_id_cd
		AND m.person_id_cd = mi.person_id
	LEFT JOIN new_bids nb
		ON m.home_plan_id_cd = nb.home_plan_id_cd
		AND m.person_id_cd = nb.person_id_cd
)
MERGE INTO ${catalog}.${gap_schema_transformation}.member_id tgt
USING final_src src
ON tgt.home_plan_id_cd = src.home_plan_id_cd
	AND tgt.member_id_cd = src.memb_id_cd
	AND tgt.person_id = src.person_id_cd
WHEN NOT MATCHED THEN
	INSERT (
		Home_Plan_id_cd,
		member_id_cd,
		person_id,
		bid,
		CREATED_DATE,
		CREATED_BY,
		UPDATED_DATE,
		UPDATED_BY
	)
	VALUES (
		trim(src.home_plan_id_cd),
		trim(src.memb_id_cd),
		trim(src.person_id_cd),
		trim(src.bid),
		CURRENT_TIMESTAMP(),
		${CURRENT_USER},
		CURRENT_TIMESTAMP(),
		${CURRENT_USER}
	);
