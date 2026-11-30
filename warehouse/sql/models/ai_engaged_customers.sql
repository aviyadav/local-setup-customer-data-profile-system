CREATE OR REPLACE TABLE model_ai_engaged_customers AS
WITH activity AS (
    SELECT customer_id, ai_article_views, articles_viewed, engagement_score, favorite_category
    FROM customer_profiles
    WHERE ai_article_views >= 2
),
mail AS (
    SELECT customer_id, list(alias_id)[1] AS email
    FROM identity_map WHERE alias_type = 'email' GROUP BY customer_id
)
SELECT
    a.customer_id,
    m.email,
    a.ai_article_views,
    a.articles_viewed,
    a.engagement_score,
    c.conference,
    c.ticket_type,
    CASE WHEN c.customer_id IS NOT NULL THEN 'ai_reader_and_attendee' ELSE 'ai_reader' END AS audience,
    'AI Conference invite' AS campaign,
    CURRENT_TIMESTAMP AS modeled_at
FROM activity a
LEFT JOIN conference_registrations c ON a.customer_id = c.customer_id
LEFT JOIN mail m ON a.customer_id = m.customer_id
ORDER BY a.ai_article_views DESC;
