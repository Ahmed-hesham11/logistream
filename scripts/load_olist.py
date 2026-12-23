import pandas as pd
from sqlalchemy import create_engine, text

RAW = "data/raw/olist"
engine = create_engine("postgresql+psycopg2://logistream:logistream@localhost:5433/logistream")

with engine.begin() as conn:
    conn.execute(text("CREATE SCHEMA IF NOT EXISTS ops"))

tables = {
    "olist_orders_dataset.csv": "orders",
    "olist_customers_dataset.csv": "customers",
    "olist_sellers_dataset.csv": "sellers",
    "olist_order_items_dataset.csv": "order_items",
}

for fname, table in tables.items():
    df = pd.read_csv(f"{RAW}/{fname}")
    df.to_sql(table, engine, schema="ops", if_exists="replace", index=False)
    print(f"{table}: {len(df)} rows")
