-- Q1: Normalized PostgreSQL schema for the Zomato restaurant dataset.
-- The design deliberately separates location, restaurant facts, cuisines, menu,
-- and service listings to avoid storing repeating comma/list values in one flat table.

DROP TABLE IF EXISTS restaurant_listings CASCADE;
DROP TABLE IF EXISTS restaurant_menu_items CASCADE;
DROP TABLE IF EXISTS restaurant_cuisines CASCADE;
DROP TABLE IF EXISTS service_listings CASCADE;
DROP TABLE IF EXISTS menu_items CASCADE;
DROP TABLE IF EXISTS cuisines CASCADE;
DROP TABLE IF EXISTS restaurants CASCADE;
DROP TABLE IF EXISTS locations CASCADE;
DROP TABLE IF EXISTS raw_zomato_staging CASCADE;

CREATE TABLE locations (
    location_id      BIGSERIAL PRIMARY KEY,
    neighborhood     TEXT NOT NULL,
    listed_city      TEXT NOT NULL,
    UNIQUE (neighborhood, listed_city)
);

CREATE TABLE restaurants (
    restaurant_id    BIGSERIAL PRIMARY KEY,
    name             TEXT NOT NULL,
    address          TEXT,
    location_id      BIGINT NOT NULL REFERENCES locations(location_id),
    online_order     BOOLEAN NOT NULL DEFAULT FALSE,
    book_table       BOOLEAN NOT NULL DEFAULT FALSE,
    rate             NUMERIC(3,2),
    votes            INTEGER NOT NULL DEFAULT 0 CHECK (votes >= 0),
    phone            TEXT,
    rest_type        TEXT,
    approx_cost_two  INTEGER CHECK (approx_cost_two IS NULL OR approx_cost_two >= 0),
    UNIQUE (name, address, location_id)
);

CREATE TABLE cuisines (
    cuisine_id       BIGSERIAL PRIMARY KEY,
    cuisine_name     TEXT NOT NULL UNIQUE
);

CREATE TABLE restaurant_cuisines (
    restaurant_id    BIGINT NOT NULL REFERENCES restaurants(restaurant_id) ON DELETE CASCADE,
    cuisine_id       BIGINT NOT NULL REFERENCES cuisines(cuisine_id) ON DELETE CASCADE,
    PRIMARY KEY (restaurant_id, cuisine_id)
);

CREATE TABLE menu_items (
    menu_item_id     BIGSERIAL PRIMARY KEY,
    item_name        TEXT NOT NULL UNIQUE
);

CREATE TABLE restaurant_menu_items (
    restaurant_id    BIGINT NOT NULL REFERENCES restaurants(restaurant_id) ON DELETE CASCADE,
    menu_item_id     BIGINT NOT NULL REFERENCES menu_items(menu_item_id) ON DELETE CASCADE,
    PRIMARY KEY (restaurant_id, menu_item_id)
);

CREATE TABLE service_listings (
    listing_id       BIGSERIAL PRIMARY KEY,
    listing_type     TEXT NOT NULL,
    listing_city     TEXT NOT NULL,
    UNIQUE (listing_type, listing_city)
);

CREATE TABLE restaurant_listings (
    restaurant_id    BIGINT NOT NULL REFERENCES restaurants(restaurant_id) ON DELETE CASCADE,
    listing_id       BIGINT NOT NULL REFERENCES service_listings(listing_id) ON DELETE CASCADE,
    PRIMARY KEY (restaurant_id, listing_id)
);

-- Staging table matching the included `data/zomato.csv` headers. Use this table only as a landing zone.
CREATE TABLE raw_zomato_staging (
    address                          TEXT,
    name                             TEXT,
    online_order                     TEXT,
    book_table                       TEXT,
    rate                             TEXT,
    votes                            TEXT,
    phone                            TEXT,
    location                         TEXT,
    rest_type                        TEXT,
    cuisines                         TEXT,
    approx_cost_for_two_people       TEXT,
    menu_item                        TEXT,
    listed_in_type                   TEXT,
    listed_in_city                   TEXT
);

CREATE INDEX idx_restaurants_location ON restaurants(location_id);
CREATE INDEX idx_restaurants_cost ON restaurants(approx_cost_two);
CREATE INDEX idx_restaurants_rate ON restaurants(rate);
CREATE INDEX idx_locations_city ON locations(listed_city);
CREATE INDEX idx_service_listing_type_city ON service_listings(listing_type, listing_city);
