-- RetailPulse Gold Dimension Validation - DEV
-- Run after the first successful Gold pipeline update.

-- 1. Overall dimension row counts and surrogate-key uniqueness.
SELECT 'dim_customer' AS table_name, COUNT(*) AS row_count,
       COUNT(DISTINCT customer_sk) AS distinct_surrogate_keys,
       COUNT(DISTINCT customer_id) AS distinct_business_keys
FROM retail_pulse_dev.gold.dim_customer
UNION ALL
SELECT 'dim_product', COUNT(*), COUNT(DISTINCT product_sk), COUNT(DISTINCT product_id)
FROM retail_pulse_dev.gold.dim_product
UNION ALL
SELECT 'dim_seller', COUNT(*), COUNT(DISTINCT seller_sk), COUNT(DISTINCT seller_id)
FROM retail_pulse_dev.gold.dim_seller
UNION ALL
SELECT 'dim_geography', COUNT(*), COUNT(DISTINCT geography_sk), COUNT(DISTINCT geolocation_zip_code_prefix)
FROM retail_pulse_dev.gold.dim_geography
UNION ALL
SELECT 'dim_date', COUNT(*), COUNT(DISTINCT date_key), COUNT(DISTINCT full_date)
FROM retail_pulse_dev.gold.dim_date;

-- 2. Customer business-key / surrogate-key duplicates (expected: zero rows).
SELECT customer_id, COUNT(*) AS row_count, COUNT(DISTINCT customer_sk) AS key_count
FROM retail_pulse_dev.gold.dim_customer
GROUP BY customer_id
HAVING COUNT(*) <> 1 OR COUNT(DISTINCT customer_sk) <> 1;

-- 3. Product business-key / surrogate-key duplicates (expected: zero rows).
SELECT product_id, COUNT(*) AS row_count, COUNT(DISTINCT product_sk) AS key_count
FROM retail_pulse_dev.gold.dim_product
GROUP BY product_id
HAVING COUNT(*) <> 1 OR COUNT(DISTINCT product_sk) <> 1;

-- 4. Seller business-key / surrogate-key duplicates (expected: zero rows).
SELECT seller_id, COUNT(*) AS row_count, COUNT(DISTINCT seller_sk) AS key_count
FROM retail_pulse_dev.gold.dim_seller
GROUP BY seller_id
HAVING COUNT(*) <> 1 OR COUNT(DISTINCT seller_sk) <> 1;

-- 5. Postal-prefix uniqueness (expected: zero rows).
SELECT geolocation_zip_code_prefix, COUNT(*) AS row_count,
       COUNT(DISTINCT geography_sk) AS key_count
FROM retail_pulse_dev.gold.dim_geography
GROUP BY geolocation_zip_code_prefix
HAVING COUNT(*) <> 1 OR COUNT(DISTINCT geography_sk) <> 1;

-- 6. Invalid geographic coordinates (expected: zero rows).
SELECT *
FROM retail_pulse_dev.gold.dim_geography
WHERE (center_latitude IS NOT NULL AND center_latitude NOT BETWEEN -90 AND 90)
   OR (center_longitude IS NOT NULL AND center_longitude NOT BETWEEN -180 AND 180);

-- 7. Untranslated product categories (review the result; may be non-zero).
SELECT product_category_name, COUNT(*) AS products_without_translation
FROM retail_pulse_dev.gold.dim_product
WHERE product_category_name IS NOT NULL
  AND product_category_name_english IS NULL
GROUP BY product_category_name
ORDER BY products_without_translation DESC;

-- 8. Real customer count versus Olist customer-record count.
SELECT COUNT(*) AS customer_records,
       COUNT(DISTINCT customer_unique_id) AS real_customers,
       COUNT_IF(customer_unique_id IS NULL) AS records_without_real_customer_id
FROM retail_pulse_dev.gold.dim_customer;

-- 9. Date coverage and key checks.
SELECT MIN(full_date) AS min_date,
       MAX(full_date) AS max_date,
       COUNT(*) AS calendar_days,
       COUNT(DISTINCT date_key) AS distinct_date_keys,
       COUNT_IF(date_key <> CAST(date_format(full_date, 'yyyyMMdd') AS INT)) AS invalid_date_keys
FROM retail_pulse_dev.gold.dim_date;

-- 10. Deterministic-key format checks.
SELECT COUNT_IF(customer_sk <> CONCAT('CUST~', lower(trim(customer_id)))) AS invalid_customer_keys
FROM retail_pulse_dev.gold.dim_customer;

SELECT COUNT_IF(product_sk <> CONCAT('PROD~', lower(trim(product_id)))) AS invalid_product_keys
FROM retail_pulse_dev.gold.dim_product;

SELECT COUNT_IF(seller_sk <> CONCAT('SELL~', lower(trim(seller_id)))) AS invalid_seller_keys
FROM retail_pulse_dev.gold.dim_seller;

SELECT COUNT_IF(geography_sk <> CONCAT('GEO~', trim(geolocation_zip_code_prefix))) AS invalid_geography_keys
FROM retail_pulse_dev.gold.dim_geography;