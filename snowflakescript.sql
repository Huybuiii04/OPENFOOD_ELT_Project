-- One-time setup. Safe to run again: it does not drop existing data.
USE ROLE ACCOUNTADMIN;

CREATE DATABASE IF NOT EXISTS FOOD;
CREATE SCHEMA IF NOT EXISTS FOOD.RAW;
USE SCHEMA FOOD.RAW;

CREATE STORAGE INTEGRATION IF NOT EXISTS raw_food_s3_int
TYPE = EXTERNAL_STAGE
STORAGE_PROVIDER = S3
ENABLED = TRUE
STORAGE_AWS_ROLE_ARN = 'arn:aws:iam::035934723811:role/S3tosnowflake'
STORAGE_ALLOWED_LOCATIONS = ('s3://raw-food-project/bronze/');

-- Copy STORAGE_AWS_IAM_USER_ARN and STORAGE_AWS_EXTERNAL_ID into the trust policy of the AWS role
DESC STORAGE INTEGRATION raw_food_s3_int;

CREATE STAGE IF NOT EXISTS s3_food_stage
  STORAGE_INTEGRATION = raw_food_s3_int
  URL = 's3://raw-food-project/bronze/'
  FILE_FORMAT = (
    TYPE = 'CSV'
    FIELD_DELIMITER = ','
    SKIP_HEADER = 1
    FIELD_OPTIONALLY_ENCLOSED_BY = '"'
    NULL_IF = ('', 'NULL')
  );

-- Test kết nối
LIST @s3_food_stage;

-- A PRODUCTS_RAW table created by an older version has no loaded_at column.
-- Drop that table first, then run this script and reload it from S3.
CREATE TABLE IF NOT EXISTS products_raw (
  id STRING,
  code STRING,
  product_name STRING,
  brands STRING,
  countries STRING,
  categories STRING,
  ingredients_text STRING,
  nutriscore_grade STRING,
  energy_100g FLOAT,
  sugars_100g FLOAT,
  loaded_at TIMESTAMP_NTZ  -- when the source file was written to S3
);

-- Loading is done by the load_to_snowflake task (airflow/scripts/load_snowflake.py).

-- Check data counts after `dbt build`:
-- SELECT 'RAW' AS layer, COUNT(*) FROM FOOD.RAW.PRODUCTS_RAW
-- UNION ALL
-- SELECT 'SILVER - Products', COUNT(*) FROM FOOD.SILVER.STG_PRODUCTS
-- UNION ALL
-- SELECT 'GOLD - Fact', COUNT(*) FROM FOOD.GOLD.FACT_NUTRITION
-- UNION ALL
-- SELECT 'GOLD - Dim Product', COUNT(*) FROM FOOD.GOLD.DIM_PRODUCT;
