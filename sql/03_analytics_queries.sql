-- Q1: Required business analytics queries on the normalized schema.

-- 1) Total number of restaurants and average approximate cost for restaurants offering Delivery.
SELECT
    COUNT(DISTINCT r.restaurant_id) AS total_delivery_restaurants,
    ROUND(AVG(r.approx_cost_two), 2) AS avg_approx_cost_two
FROM restaurants r
JOIN restaurant_listings rl ON rl.restaurant_id = r.restaurant_id
JOIN service_listings sl ON sl.listing_id = rl.listing_id
WHERE sl.listing_type = 'Delivery';

-- 2) Effect of online ordering on pricing, grouped by online_order and listed city.
SELECT
    sl.listing_city,
    r.online_order,
    ROUND(AVG(r.approx_cost_two), 2) AS avg_approx_cost_two,
    SUM(r.votes) AS total_votes,
    COUNT(DISTINCT r.restaurant_id) AS restaurant_count
FROM restaurants r
JOIN restaurant_listings rl ON rl.restaurant_id = r.restaurant_id
JOIN service_listings sl ON sl.listing_id = rl.listing_id
GROUP BY sl.listing_city, r.online_order
ORDER BY sl.listing_city ASC, r.online_order DESC;

-- 3) Top-tier dining neighborhoods: avg rating > 4.2 and at least 50 restaurants.
SELECT
    l.neighborhood,
    l.listed_city,
    COUNT(DISTINCT r.restaurant_id) AS restaurant_count,
    ROUND(AVG(r.rate), 2) AS avg_rating
FROM restaurants r
JOIN locations l ON l.location_id = r.location_id
WHERE r.rate IS NOT NULL
GROUP BY l.neighborhood, l.listed_city
HAVING AVG(r.rate) > 4.2 AND COUNT(DISTINCT r.restaurant_id) >= 50
ORDER BY avg_rating DESC, restaurant_count DESC, l.neighborhood ASC;

-- 4) Pricing tier dashboard by city.
SELECT
    l.listed_city AS city,
    CASE
        WHEN r.approx_cost_two <= 500 THEN 'Budget'
        WHEN r.approx_cost_two < 1000 THEN 'Mid-Range'
        ELSE 'Premium'
    END AS price_tier,
    COUNT(DISTINCT r.restaurant_id) AS restaurant_count,
    ROUND(AVG(r.rate), 2) AS avg_rating
FROM restaurants r
JOIN locations l ON l.location_id = r.location_id
WHERE r.approx_cost_two IS NOT NULL
GROUP BY l.listed_city,
    CASE
        WHEN r.approx_cost_two <= 500 THEN 'Budget'
        WHEN r.approx_cost_two < 1000 THEN 'Mid-Range'
        ELSE 'Premium'
    END
ORDER BY city ASC, restaurant_count DESC;
