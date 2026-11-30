CREATE OR REPLACE TABLE model_engaged_non_premium AS
WITH mail AS (
    SELECT customer_id, list(alias_id)[1] AS email
    FROM identity_map WHERE alias_type = 'email' GROUP BY customer_id
)
SELECT p.customer_id, m.email, p.engagement_score, p.articles_viewed, p.active_days,
       COALESCE(s.tier, 'free') AS current_tier,
       'Premium upsell' AS campaign,
       CURRENT_TIMESTAMP AS modeled_at
FROM customer_profiles p
LEFT JOIN subscriptions s ON s.customer_id = p.customer_id
LEFT JOIN mail m ON m.customer_id = p.customer_id
WHERE COALESCE(s.tier, 'free') = 'free' AND p.engagement_score >= 25
ORDER BY p.engagement_score DESC;
