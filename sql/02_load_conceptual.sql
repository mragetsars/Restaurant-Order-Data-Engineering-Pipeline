-- Q1: Conceptual loading script for PostgreSQL.
-- Run this file from the repository root so the repository-relative CSV path resolves correctly.

-- 1) Load the flat file into the staging table.
-- Keep `\copy` on one physical line: psql meta-commands are newline-terminated.
\encoding UTF8
\copy raw_zomato_staging (address, name, online_order, book_table, rate, votes, phone, location, rest_type, cuisines, approx_cost_for_two_people, menu_item, listed_in_type, listed_in_city) FROM 'data/zomato.csv' WITH (FORMAT csv, HEADER true);

-- 2) Normalize locations.
INSERT INTO locations (neighborhood, listed_city)
SELECT DISTINCT
    COALESCE(NULLIF(TRIM(location), ''), 'Unknown') AS neighborhood,
    COALESCE(NULLIF(TRIM(listed_in_city), ''), 'Unknown') AS listed_city
FROM raw_zomato_staging
WHERE name IS NOT NULL AND TRIM(name) <> ''
ON CONFLICT (neighborhood, listed_city) DO NOTHING;

-- 3) Normalize restaurants.
INSERT INTO restaurants (
    name, address, location_id, online_order, book_table, rate, votes, phone, rest_type, approx_cost_two
)
SELECT DISTINCT ON (s.name, s.address, l.location_id)
    TRIM(s.name),
    s.address,
    l.location_id,
    LOWER(COALESCE(s.online_order, 'no')) = 'yes' AS online_order,
    LOWER(COALESCE(s.book_table, 'no')) = 'yes' AS book_table,
    CASE
        WHEN s.rate ~ '^[0-9]+(\.[0-9]+)?/5' THEN split_part(s.rate, '/', 1)::NUMERIC(3,2)
        ELSE NULL
    END AS rate,
    COALESCE(NULLIF(regexp_replace(s.votes, '[^0-9]', '', 'g'), ''), '0')::INTEGER AS votes,
    NULLIF(TRIM(s.phone), '') AS phone,
    NULLIF(TRIM(s.rest_type), '') AS rest_type,
    NULLIF(regexp_replace(s.approx_cost_for_two_people, '[^0-9]', '', 'g'), '')::INTEGER AS approx_cost_two
FROM raw_zomato_staging s
JOIN locations l
  ON l.neighborhood = COALESCE(NULLIF(TRIM(s.location), ''), 'Unknown')
 AND l.listed_city = COALESCE(NULLIF(TRIM(s.listed_in_city), ''), 'Unknown')
WHERE s.name IS NOT NULL AND TRIM(s.name) <> ''
ON CONFLICT (name, address, location_id) DO NOTHING;

-- 4) Normalize cuisine tokens. PostgreSQL regexp_split_to_table handles comma-separated values.
INSERT INTO cuisines (cuisine_name)
SELECT DISTINCT TRIM(token) AS cuisine_name
FROM raw_zomato_staging s
CROSS JOIN LATERAL regexp_split_to_table(COALESCE(s.cuisines, ''), ',') AS token
WHERE TRIM(token) <> ''
ON CONFLICT (cuisine_name) DO NOTHING;

INSERT INTO restaurant_cuisines (restaurant_id, cuisine_id)
SELECT DISTINCT r.restaurant_id, c.cuisine_id
FROM raw_zomato_staging s
JOIN locations l
  ON l.neighborhood = COALESCE(NULLIF(TRIM(s.location), ''), 'Unknown')
 AND l.listed_city = COALESCE(NULLIF(TRIM(s.listed_in_city), ''), 'Unknown')
JOIN restaurants r ON r.name = TRIM(s.name) AND r.address IS NOT DISTINCT FROM s.address AND r.location_id = l.location_id
CROSS JOIN LATERAL regexp_split_to_table(COALESCE(s.cuisines, ''), ',') AS token
JOIN cuisines c ON c.cuisine_name = TRIM(token)
WHERE TRIM(token) <> ''
ON CONFLICT DO NOTHING;

-- 5) Normalize listing/service types.
INSERT INTO service_listings (listing_type, listing_city)
SELECT DISTINCT
    COALESCE(NULLIF(TRIM(listed_in_type), ''), 'Unknown'),
    COALESCE(NULLIF(TRIM(listed_in_city), ''), 'Unknown')
FROM raw_zomato_staging
ON CONFLICT (listing_type, listing_city) DO NOTHING;

INSERT INTO restaurant_listings (restaurant_id, listing_id)
SELECT DISTINCT r.restaurant_id, sl.listing_id
FROM raw_zomato_staging s
JOIN locations l
  ON l.neighborhood = COALESCE(NULLIF(TRIM(s.location), ''), 'Unknown')
 AND l.listed_city = COALESCE(NULLIF(TRIM(s.listed_in_city), ''), 'Unknown')
JOIN restaurants r ON r.name = TRIM(s.name) AND r.address IS NOT DISTINCT FROM s.address AND r.location_id = l.location_id
JOIN service_listings sl
  ON sl.listing_type = COALESCE(NULLIF(TRIM(s.listed_in_type), ''), 'Unknown')
 AND sl.listing_city = COALESCE(NULLIF(TRIM(s.listed_in_city), ''), 'Unknown')
ON CONFLICT DO NOTHING;

-- 6) Normalize menu items from the raw menu_item field.
-- The provided CSV stores menu values as text; this conceptual script extracts
-- readable tokens by removing common list punctuation and splitting on commas.
INSERT INTO menu_items (item_name)
SELECT DISTINCT TRIM(token) AS item_name
FROM raw_zomato_staging s
CROSS JOIN LATERAL regexp_split_to_table(
    regexp_replace(COALESCE(s.menu_item, ''), '[\[\]"'']', '', 'g'),
    ','
) AS token
WHERE TRIM(token) <> ''
ON CONFLICT (item_name) DO NOTHING;

INSERT INTO restaurant_menu_items (restaurant_id, menu_item_id)
SELECT DISTINCT r.restaurant_id, mi.menu_item_id
FROM raw_zomato_staging s
JOIN locations l
  ON l.neighborhood = COALESCE(NULLIF(TRIM(s.location), ''), 'Unknown')
 AND l.listed_city = COALESCE(NULLIF(TRIM(s.listed_in_city), ''), 'Unknown')
JOIN restaurants r ON r.name = TRIM(s.name) AND r.address IS NOT DISTINCT FROM s.address AND r.location_id = l.location_id
CROSS JOIN LATERAL regexp_split_to_table(
    regexp_replace(COALESCE(s.menu_item, ''), '[\[\]"'']', '', 'g'),
    ','
) AS token
JOIN menu_items mi ON mi.item_name = TRIM(token)
WHERE TRIM(token) <> ''
ON CONFLICT DO NOTHING;
