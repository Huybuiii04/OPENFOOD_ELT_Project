# openfood_project (dbt)

Transforms `FOOD.RAW.PRODUCTS_RAW` in Snowflake into SILVER and GOLD tables.
See the [main README](../README.md) for the full pipeline and setup.

| Folder | Content |
|--------|---------|
| `models/silver` | Cleaned products, plus one row per product and brand, category or country |
| `models/gold` | Dimensions, bridge tables and `fact_nutrition` |
| `models/monitoring` | Duplicate check report |
| `snapshots` | `snap_products`, the SCD Type 2 history behind `dim_product` |
| `macros` | Text cleaning and schema naming |
| `tests` | Nutrition value range check |

Run from this folder, with `../.env` filled in:

```bash
dbt deps
dotenv -f ../.env run -- dbt build --profiles-dir .
```

Use `dbt build` rather than `dbt run`: `dim_product` needs the snapshot, which `dbt run` skips.
