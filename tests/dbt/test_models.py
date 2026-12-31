"""Compile the dbt project offline and run its SQL on DuckDB.

This checks the transformation logic, not Snowflake itself: FLATTEN and the
snapshot are replaced with equivalents because DuckDB has neither.
"""
import os
import re
import shutil
import subprocess
from pathlib import Path

import duckdb
import pytest
import sqlglot

ROOT = Path(__file__).resolve().parents[2]
PROJECT = ROOT / "openfood_project"

# id, code, name, brands, countries, categories, ingredients, grade, energy, sugars, loaded_at
PRODUCTS = [
    ("1", "1", "Old name", "Coca Cola", "Spain", "", "", "a", 0, 5, "2026-01-01"),
    ("1", "1", "Swiss  Chocolate bars!", "Nestlé", "France", "en:snacks", "x", "unknown", 100, 5, "2026-02-01"),
    ("2", "2", "Sữa đậu nành", "Vinamilk", "Việt Nam", "", "", "b", -5, 120, "2026-01-01"),
    ("3", "3", "可口可乐", None, None, None, None, None, None, None, "2026-01-01"),
    (None, "4", "Éclair Häagen-Dazs Çikolata", "", "", "", "", "e", 10, 1, "2026-01-01"),
    ("5", "5", "Multi", "Coca Cola, Nestlé, Kellogg’s", "United States, España,en:france, France",
     "en:snacks, Sweet snacks", "Sucre,\n lait", "a", 0, 5, "2026-01-01"),
    ("6", "6", "!!!", "", "", "", "", None, 1, 1, "2026-01-01"),
    (None, None, "no key", "", "", "", "", None, 1, 1, "2026-01-01"),
]
SILVER = ["stg_products", "stg_brands", "stg_categories", "stg_countries"]
GOLD = [
    "dim_product", "dim_brand", "dim_category", "dim_country",
    "bridge_product_brand", "bridge_product_category", "bridge_product_country", "fact_nutrition",
]


def to_duckdb(path):
    sql = path.read_text(encoding="utf-8")
    sql = re.sub(
        r"p,\s*lateral flatten\(input => split\((p\.\w+), ','\)\) f",
        r"p cross join unnest(string_split(\1, ',')) as f(value)",
        sql,
    )
    return sqlglot.transpile(sql, read="snowflake", write="duckdb")[0]


@pytest.fixture(scope="session")
def compiled(tmp_path_factory):
    out = tmp_path_factory.mktemp("dbt")
    env = {
        **os.environ,
        "SNOWFLAKE_ACCOUNT": "dummy", "SNOWFLAKE_USER": "dummy", "SNOWFLAKE_PASSWORD": "dummy",
        "SNOWFLAKE_DATABASE": "FOOD", "SNOWFLAKE_SCHEMA": "RAW",
        "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
    }
    result = subprocess.run(
        [shutil.which("dbt"), "--warn-error", "compile", "--no-introspect", "--no-populate-cache",
         "--project-dir", str(PROJECT), "--profiles-dir", str(PROJECT),
         "--target-path", str(out / "target"), "--log-path", str(out / "logs")],
        env=env, capture_output=True, text=True, encoding="utf-8", timeout=180,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    return out / "target" / "compiled" / "openfood_project"


@pytest.fixture(scope="session")
def warehouse(compiled):
    db = duckdb.connect()
    db.execute("attach ':memory:' as FOOD")
    for schema in ("RAW", "silver", "gold", "snapshots", "monitoring"):
        db.execute(f"create schema FOOD.{schema}")
    db.execute("""create table FOOD.RAW.PRODUCTS_RAW (
        id text, code text, product_name text, brands text, countries text, categories text,
        ingredients_text text, nutriscore_grade text, energy_100g double, sugars_100g double,
        loaded_at timestamp)""")
    db.executemany(f"insert into FOOD.RAW.PRODUCTS_RAW values ({','.join('?' * 11)})", PRODUCTS)

    def build(schema, name, folder):
        db.execute(f"create table FOOD.{schema}.{name} as {to_duckdb(compiled / 'models' / folder / (name + '.sql'))}")

    for name in SILVER:
        build("silver", name, "silver")
    # Stand-in for `dbt snapshot`: the current version of each product plus one expired version
    db.execute("""create table FOOD.snapshots.snap_products as
        select *, timestamp '2026-02-02' as dbt_valid_from, null::timestamp as dbt_valid_to
        from FOOD.silver.stg_products""")
    db.execute("""insert into FOOD.snapshots.snap_products
        select * replace (timestamp '2026-01-02' as dbt_valid_from, timestamp '2026-02-02' as dbt_valid_to)
        from FOOD.snapshots.snap_products where id = '1'""")
    for name in GOLD:
        build("gold", name, "gold")
    build("monitoring", "duplicate_check_report", "monitoring")
    db.execute("use FOOD")
    return db


def column(db, sql):
    return [row[0] for row in db.execute(sql).fetchall()]


def test_product_names_are_cleaned(warehouse):
    assert dict(warehouse.execute("select id, product_name from silver.stg_products").fetchall()) == {
        "1": "Swiss Chocolate bars",
        "2": "Sua dau nanh",
        "3": "可口可乐",
        "4": "Eclair Haagen-Dazs Cikolata",  # id falls back to the barcode
        "5": "Multi",
    }


def test_latest_record_wins(warehouse):
    assert column(warehouse, "select brands from silver.stg_products where id = '1'") == ["nestle"]


def test_nutrition_values(warehouse):
    rows = warehouse.execute(
        "select id, energy_100g, sugars_100g, nutriscore_grade from silver.stg_products where id in ('2', '5') order by id"
    ).fetchall()
    assert rows == [("2", None, None, "B"), ("5", 0, 5, "A")]


def test_lists_are_split_and_deduplicated(warehouse):
    assert column(warehouse, "select brand_name from gold.bridge_product_brand where product_id = '5' order by 1") == [
        "coca cola", "kelloggs", "nestle"]
    assert column(warehouse, "select country_code from gold.bridge_product_country where product_id = '5' order by 1") == [
        "ESPANA", "FRANCE", "UNITED STATES"]


def test_fact_has_one_row_per_product(warehouse):
    assert warehouse.execute(
        "select count(*), count(distinct product_id), count(product_sk) from gold.fact_nutrition"
    ).fetchone() == (5, 5, 5)


def test_dbt_data_tests_pass(compiled, warehouse):
    files = [
        path for path in compiled.rglob("*.sql")
        if any(part.endswith(".yml") for part in path.parts) or "tests" in path.relative_to(compiled).parts
    ]
    assert len(files) >= 40
    failures = {path.name: rows for path in files if (rows := warehouse.execute(to_duckdb(path)).fetchall())}
    assert failures == {}


def test_readme_queries_run(warehouse):
    queries = re.findall(r"```sql\n(.*?)```", (ROOT / "README.md").read_text(encoding="utf-8"), re.S)
    assert queries
    for query in queries:
        warehouse.execute(sqlglot.transpile(query, read="snowflake", write="duckdb")[0])


def test_profile_has_no_literal_credentials():
    profile = (PROJECT / "profiles.yml").read_text(encoding="utf-8")
    values = re.findall(r"^\s*(?:account|user|password):\s*(.+)$", profile, re.M)
    assert len(values) == 3
    assert all("env_var(" in value for value in values)
