-- Customer 360: behavioural features + identity + existing lakehouse tables
CREATE OR REPLACE TABLE customer_profiles AS
WITH resolved AS (
    SELECT COALESCE(m.customer_id, e.user_id, e.anonymous_id) AS customer_id, e.*
    FROM mobile_events e
    LEFT JOIN identity_map m ON m.alias_id = COALESCE(e.user_id, e.anonymous_id)
),
agg AS (
    SELECT
        customer_id,
        COUNT(*)                                                                  AS total_events,
        COUNT(*) FILTER (WHERE event_name = 'Article Viewed')                     AS articles_viewed,
        COUNT(*) FILTER (WHERE event_name = 'Article Viewed' AND category = 'AI') AS ai_article_views,
        COUNT(*) FILTER (WHERE event_name = 'Article Bookmarked')                 AS articles_bookmarked,
        COUNT(*) FILTER (WHERE event_name = 'Push Notification Clicked')          AS push_clicks,
        COUNT(*) FILTER (WHERE event_name = 'Mobile App Opened')                  AS app_opens,
        COUNT(DISTINCT article_id)                                                AS distinct_articles,
        COUNT(DISTINCT category)                                                  AS distinct_categories,
        COUNT(DISTINCT event_date)                                                AS active_days,
        SUM(COALESCE(duration_seconds, 0))                                        AS total_read_seconds,
        MIN(event_ts)                                                             AS first_seen,
        MAX(event_ts)                                                             AS last_seen
    FROM resolved GROUP BY customer_id
),
fav AS (
    SELECT customer_id, category AS favorite_category FROM (
        SELECT customer_id, category,
               ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY COUNT(*) DESC, category) AS rn
        FROM resolved WHERE category IS NOT NULL GROUP BY customer_id, category
    ) t WHERE rn = 1
),
emails AS (
    SELECT customer_id, list(alias_id) AS emails
    FROM (SELECT DISTINCT customer_id, alias_id FROM identity_map WHERE alias_type = 'email') t
    GROUP BY customer_id
),
anons AS (
    SELECT customer_id, list(alias_id) AS anonymous_ids
    FROM (SELECT DISTINCT customer_id, alias_id FROM identity_map WHERE alias_type = 'anonymous_id') t
    GROUP BY customer_id
),
conf AS (
    SELECT customer_id, COUNT(*) AS conferences_registered,
           list(conference) AS conferences, list(ticket_type) AS ticket_types
    FROM (SELECT DISTINCT customer_id, conference, ticket_type FROM conference_registrations) t
    GROUP BY customer_id
),
sub AS (
    SELECT customer_id, MAX(tier) AS subscription_tier, MAX(mrr) AS mrr
    FROM subscriptions GROUP BY customer_id
)
SELECT
    a.*,
    f.favorite_category,
    e.emails,
    n.anonymous_ids,
    COALESCE(c.conferences_registered, 0) AS conferences_registered,
    c.conferences,
    c.ticket_types,
    COALESCE(s.subscription_tier, 'free') AS subscription_tier,
    COALESCE(s.mrr, 0.0)                  AS mrr,
    COALESCE(s.subscription_tier, 'free') <> 'free' AS is_premium,
    ROUND(LEAST(100.0,
          2.0 * a.articles_viewed
        + 5.0 * a.articles_bookmarked
        + 3.0 * a.push_clicks
        + 1.0 * a.app_opens
        + 6.0 * COALESCE(c.conferences_registered, 0)
        + 0.02 * a.total_read_seconds), 1) AS engagement_score,
    a.ai_article_views >= 2 AS ai_interest_flag,
    CURRENT_TIMESTAMP AS profile_updated_at
FROM agg a
LEFT JOIN fav    f USING (customer_id)
LEFT JOIN emails e USING (customer_id)
LEFT JOIN anons  n USING (customer_id)
LEFT JOIN conf   c USING (customer_id)
LEFT JOIN sub    s USING (customer_id);
