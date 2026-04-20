import pandas as pd
from sqlalchemy import create_engine

engine = create_engine('postgresql://user:choco@localhost:5434/choco_pipeline')

files = {
    "calendar": "data/calendar.csv",
    "products": "data/products.csv",
    "customers": "data/customers.csv",
    "sales": "data/sales.csv",
    "stores": "data/stores.csv",
}

for table, path in files.items():
    df = pd.read_csv(path)
    df.to_sql(table, engine, if_exists="replace", index=False)
    print(f"Ingested {table} into {table}")