import pandas as pd
import os
from datetime import datetime, timedelta

OUT = os.path.join(os.path.dirname(os.path.dirname(__file__)), "sample_data")
os.makedirs(OUT, exist_ok=True)


def generate_customers(n=10):
    data = []
    for i in range(1, n+1):
        data.append({
            "customer_id": f"CUST{i:04}",
            "name": f"Customer {i}",
            "country": "USA",
            "state": "CA",
            "city": "CityX",
        })
    pd.DataFrame(data).to_csv(os.path.join(OUT, "customers.csv"), index=False)


def generate_products(n=5):
    data = []
    for i in range(1, n+1):
        data.append({
            "product_id": f"PROD{i:03}",
            "name": f"Product {i}",
            "category": "Hardware",
            "unit_price": 10.0 * i
        })
    pd.DataFrame(data).to_csv(os.path.join(OUT, "products.csv"), index=False)


def generate_sales(n=50):
    start = datetime.now() - timedelta(days=60)
    rows = []
    for i in range(1, n+1):
        order_date = (start + timedelta(days=i % 30)).strftime("%Y-%m-%d")
        rows.append({
            "order_id": f"ORD{i:05}",
            "order_date": order_date,
            "customer_id": f"CUST{(i%10)+1:04}",
            "product_id": f"PROD{(i%5)+1:03}",
            "qty": (i % 7) + 1,
            "unit_price": float(((i % 5) + 1) * 10),
            "warehouse": "WH1"
        })
    pd.DataFrame(rows).to_csv(os.path.join(OUT, "sales.csv"), index=False)


if __name__ == "__main__":
    generate_customers()
    generate_products()
    generate_sales()
    print(f"Sample data written to {OUT}")