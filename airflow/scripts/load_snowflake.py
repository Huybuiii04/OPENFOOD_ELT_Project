import os

# Database, stage and table are created once by snowflakescript.sql.
# COPY skips files it has already loaded, so rerunning this is safe.
# A malformed file aborts the load instead of silently losing rows.
COPY_SQL = """
COPY INTO FOOD.RAW.PRODUCTS_RAW (
    id, code, product_name, brands, countries, categories,
    ingredients_text, nutriscore_grade, energy_100g, sugars_100g, loaded_at
)
FROM (
    SELECT $1, $2, $3, $4, $5, $6, $7, $8,
           TRY_TO_DOUBLE($9), TRY_TO_DOUBLE($10),
           METADATA$FILE_LAST_MODIFIED
    FROM @FOOD.RAW.S3_FOOD_STAGE
)
PATTERN = '.*product_part_.*[.]csv'
ON_ERROR = 'ABORT_STATEMENT'
"""

def load_raw_products(**context):
    """Load new S3 files into FOOD.RAW.PRODUCTS_RAW."""
    # Imported here so the DAG can still be parsed without the connector.
    import snowflake.connector

    conn = snowflake.connector.connect(
        account=os.environ["SNOWFLAKE_ACCOUNT"],
        user=os.environ["SNOWFLAKE_USER"],
        password=os.environ["SNOWFLAKE_PASSWORD"],
        warehouse=os.environ["SNOWFLAKE_WAREHOUSE"],
        role=os.getenv("SNOWFLAKE_ROLE") or "ACCOUNTADMIN",
    )
    try:
        for row in conn.cursor().execute(COPY_SQL):
            print(row)
    finally:
        conn.close()
