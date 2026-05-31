-- Q1: total restaurants and average approximate cost for Delivery
USE DS_CA2;
SELECT
    COUNT(DISTINCT n.restaurant_id) AS total_restaurants,
    ROUND(AVG(n.approx_cost), 2) AS avg_approx_cost
FROM namayandegi n
JOIN Has_services hs
    ON n.branch_id = hs.branch_id
JOIN services s
    ON hs.service_id = s.service_id
WHERE s.type = 'Delivery';

-- Q2: effect of online orders on pricing, broken down by city
SELECT
    n.city,
    o.online_order,
    ROUND(AVG(n.approx_cost), 2) AS avg_approx_cost,
    SUM(COALESCE(n.votes, 0)) AS total_votes
FROM namayandegi n
JOIN Has_option ho
    ON n.branch_id = ho.branch_id
JOIN options o
    ON ho.option_id = o.option_id
GROUP BY n.city, o.online_order
ORDER BY n.city ASC, o.online_order ASC;

-- Q3: neighborhoods with avg rating > 4.2 and at least 50 restaurants
SELECT
    n.location AS neighborhood,
    ROUND(AVG(n.rate), 2) AS avg_rating,
    COUNT(DISTINCT n.restaurant_id) AS total_restaurants
FROM namayandegi n
WHERE n.location IS NOT NULL
  AND TRIM(n.location) <> ''
GROUP BY n.location
HAVING AVG(n.rate) > 4.2
   AND COUNT(DISTINCT n.restaurant_id) >= 50
ORDER BY avg_rating DESC, total_restaurants DESC;

-- Q4: pricing tiers by city
SELECT
    n.city,
    CASE
        WHEN n.approx_cost <= 500 THEN 'Budget'
        WHEN n.approx_cost > 500 AND n.approx_cost < 1000 THEN 'Mid-Range'
        WHEN n.approx_cost >= 1000 THEN 'Premium'
        ELSE 'Unknown'
    END AS tier,
    COUNT(DISTINCT n.restaurant_id) AS restaurant_count,
    ROUND(AVG(n.rate), 2) AS avg_rating
FROM namayandegi n
WHERE n.city IS NOT NULL
  AND TRIM(n.city) <> ''
  AND n.approx_cost IS NOT NULL
GROUP BY
    n.city,
    CASE
        WHEN n.approx_cost <= 500 THEN 'Budget'
        WHEN n.approx_cost > 500 AND n.approx_cost < 1000 THEN 'Mid-Range'
        WHEN n.approx_cost >= 1000 THEN 'Premium'
        ELSE 'Unknown'
    END
ORDER BY
    n.city ASC,
    restaurant_count DESC;