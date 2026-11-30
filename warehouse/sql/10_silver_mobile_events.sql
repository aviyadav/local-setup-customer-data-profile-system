-- bronze (raw JSON) -> silver (typed, deduplicated behavioural events)
INSERT INTO mobile_events
SELECT message_id, user_id, anonymous_id, event_name, article_id, article_title,
       category, platform, duration_seconds, app_version, source_system,
       event_ts, CAST(event_ts AS DATE) AS event_date
FROM (
    SELECT
        b.message_id,
        b.user_id,
        b.anonymous_id,
        b.event_name,
        b.properties ->> '$.article_id'                          AS article_id,
        b.properties ->> '$.article_title'                       AS article_title,
        b.properties ->> '$.category'                            AS category,
        b.properties ->> '$.platform'                            AS platform,
        TRY_CAST(b.properties ->> '$.duration_seconds' AS INTEGER) AS duration_seconds,
        b.context    ->> '$.app.version'                         AS app_version,
        b.properties ->> '$.source_system'                       AS source_system,
        b.event_ts,
        ROW_NUMBER() OVER (PARTITION BY b.message_id ORDER BY b.event_ts) AS rn
    FROM bronze_events b
    WHERE b.event_type = 'track'
      AND b.event_ts IS NOT NULL
      AND NOT EXISTS (SELECT 1 FROM mobile_events m WHERE m.message_id = b.message_id)
) t
WHERE rn = 1;
