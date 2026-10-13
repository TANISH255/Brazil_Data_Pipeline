import pandas as pd
from pathlib import Path

root = Path(__file__).resolve().parent   # the src+tgt folder
out = root / "src"                       # split files go here

orders = pd.read_csv(root / "olist_orders_dataset.csv")
items = pd.read_csv(root / "olist_order_items_dataset.csv")
cust = pd.read_csv(
    root / "olist_customers_dataset.csv",
    dtype={"customer_zip_code_prefix": str},  # keeps leading zeros like 09790
)

orders = orders.sort_values("order_purchase_timestamp")
cut = int(len(orders) * 0.8)
parts = {"day1": orders.iloc[:cut], "day2": orders.iloc[cut:]}

for day, o in parts.items():
    for name, df in [
        ("orders", o),
        ("order_items", items[items.order_id.isin(o.order_id)]),
        ("customers", cust[cust.customer_id.isin(o.customer_id)]),
    ]:
        folder = out / name
        folder.mkdir(parents=True, exist_ok=True)
        df.to_csv(folder / f"{name}_{day}.csv", index=False)
        print(f"{name}_{day}.csv -> {len(df)} rows")