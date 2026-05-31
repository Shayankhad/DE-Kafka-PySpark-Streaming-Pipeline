USE DS_CA2;

SET FOREIGN_KEY_CHECKS = 0;
TRUNCATE TABLE Has_option;
TRUNCATE TABLE Has_services;
TRUNCATE TABLE menu;
TRUNCATE TABLE namayandegi;
TRUNCATE TABLE services;
TRUNCATE TABLE options;
TRUNCATE TABLE restaurant;
SET FOREIGN_KEY_CHECKS = 1;

-- 1) restaurant
INSERT INTO restaurant (name)
SELECT DISTINCT TRIM(name)
FROM zomato
WHERE name IS NOT NULL
  AND TRIM(name) <> '';

-- 2) options
INSERT INTO options (cuisines, online_order, book_table, rest_type)
SELECT DISTINCT
    COALESCE(NULLIF(TRIM(cuisines), ''), 'Unknown'),
    COALESCE(NULLIF(TRIM(online_order), ''), 'Unknown'),
    COALESCE(NULLIF(TRIM(book_table), ''), 'Unknown'),
    COALESCE(NULLIF(TRIM(rest_type), ''), 'Unknown')
FROM zomato
WHERE name IS NOT NULL
  AND TRIM(name) <> '';

-- 3) services
INSERT INTO services (type)
SELECT DISTINCT
    COALESCE(NULLIF(TRIM(listed_in_type), ''), 'Unknown')
FROM zomato
WHERE listed_in_type IS NOT NULL;

-- 4) namayandegi (branch / outlet)
INSERT INTO namayandegi (
    restaurant_id,
    location,
    city,
    address,
    phone,
    votes,
    rate,
    approx_cost
)
SELECT DISTINCT
    r.restaurant_id,
    NULLIF(TRIM(z.location), ''),
    NULLIF(TRIM(z.listed_in_city), ''),
    TRIM(z.address),
    NULLIF(TRIM(z.phone), ''),
    CASE
        WHEN z.votes IS NULL OR TRIM(z.votes) = '' THEN NULL
        ELSE CAST(REPLACE(TRIM(z.votes), ',', '') AS UNSIGNED)
    END,
    CASE
        WHEN z.rate IS NULL OR TRIM(z.rate) IN ('', '-', 'NEW') THEN NULL
        ELSE CAST(SUBSTRING_INDEX(TRIM(z.rate), '/', 1) AS DECIMAL(3,1))
    END,
    CASE
        WHEN z.approx_cost_for_two IS NULL OR TRIM(z.approx_cost_for_two) = '' THEN NULL
        ELSE CAST(REPLACE(TRIM(z.approx_cost_for_two), ',', '') AS UNSIGNED)
    END
FROM zomato z
JOIN restaurant r
  ON r.name = TRIM(z.name)
WHERE z.name IS NOT NULL
  AND TRIM(z.name) <> ''
  AND z.address IS NOT NULL
  AND TRIM(z.address) <> '';

-- 5) menu
-- The source column is list-like text, so we keep it as raw item text here.
INSERT INTO menu (restaurant_id, foods)
SELECT DISTINCT
    r.restaurant_id,
    TRIM(z.menu_item)
FROM zomato z
JOIN restaurant r
  ON r.name = TRIM(z.name)
WHERE z.menu_item IS NOT NULL
  AND TRIM(z.menu_item) <> ''
  AND TRIM(z.menu_item) <> '[]';

-- 6) Has_option
INSERT INTO Has_option (branch_id, option_id)
SELECT DISTINCT
    n.branch_id,
    o.option_id
FROM zomato z
JOIN restaurant r
  ON r.name = TRIM(z.name)
JOIN namayandegi n
  ON n.restaurant_id = r.restaurant_id
 AND n.address = TRIM(z.address)
JOIN options o
  ON o.cuisines = COALESCE(NULLIF(TRIM(z.cuisines), ''), 'Unknown')
 AND o.online_order = COALESCE(NULLIF(TRIM(z.online_order), ''), 'Unknown')
 AND o.book_table = COALESCE(NULLIF(TRIM(z.book_table), ''), 'Unknown')
 AND o.rest_type = COALESCE(NULLIF(TRIM(z.rest_type), ''), 'Unknown')
WHERE z.name IS NOT NULL
  AND TRIM(z.name) <> ''
  AND z.address IS NOT NULL
  AND TRIM(z.address) <> '';

-- 7) Has_services
INSERT INTO Has_services (branch_id, service_id)
SELECT DISTINCT
    n.branch_id,
    s.service_id
FROM zomato z
JOIN restaurant r
  ON r.name = TRIM(z.name)
JOIN namayandegi n
  ON n.restaurant_id = r.restaurant_id
 AND n.address = TRIM(z.address)
JOIN services s
  ON s.type = COALESCE(NULLIF(TRIM(z.listed_in_type), ''), 'Unknown')
WHERE z.name IS NOT NULL
  AND TRIM(z.name) <> ''
  AND z.address IS NOT NULL
  AND TRIM(z.address) <> '';