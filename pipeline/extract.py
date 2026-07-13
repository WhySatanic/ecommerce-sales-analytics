from datetime import date, timedelta
from io import BytesIO

import boto3
import pandas as pd
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from pipeline.config import setting


CARTS_URL = "https://dummyjson.com/carts"
PRODUCTS_URL = "https://dummyjson.com/products"


def api_session() -> requests.Session:
    session = requests.Session()
    retry = Retry(total=3, backoff_factor=1, status_forcelist=[429, 500, 502, 503, 504])
    session.mount("https://", HTTPAdapter(max_retries=retry))
    return session


def normalize_carts(payload: dict, snapshot_date: date) -> tuple[pd.DataFrame, pd.DataFrame]:
    ingested_at = pd.Timestamp.now(tz="UTC")
    orders = []
    items = []
    for cart in payload["carts"]:
        order_date = snapshot_date - timedelta(days=(cart["id"] - 1) % 30)
        orders.append(
            {
                "snapshot_date": snapshot_date,
                "order_date": order_date,
                "order_id": cart["id"],
                "customer_id": cart["userId"],
                "gross_amount": cart["total"],
                "net_revenue": cart["discountedTotal"],
                "discount_amount": round(cart["total"] - cart["discountedTotal"], 2),
                "total_products": cart["totalProducts"],
                "total_quantity": cart["totalQuantity"],
                "ingested_at": ingested_at,
            }
        )
        for line_number, product in enumerate(cart["products"], start=1):
            items.append(
                {
                    "snapshot_date": snapshot_date,
                    "order_date": order_date,
                    "order_id": cart["id"],
                    "line_number": line_number,
                    "customer_id": cart["userId"],
                    "product_id": product["id"],
                    "product_name": product["title"],
                    "unit_price": product["price"],
                    "quantity": product["quantity"],
                    "gross_amount": product["total"],
                    "discount_pct": product["discountPercentage"],
                    "net_revenue": product["discountedTotal"],
                    "ingested_at": ingested_at,
                }
            )
    return pd.DataFrame(orders), pd.DataFrame(items)


def fetch_sales(snapshot_date: date) -> dict[str, str]:
    session = api_session()
    carts_response = session.get(CARTS_URL, params={"limit": 0}, timeout=30)
    products_response = session.get(PRODUCTS_URL, params={"limit": 0}, timeout=30)
    carts_response.raise_for_status()
    products_response.raise_for_status()
    orders, items = normalize_carts(carts_response.json(), snapshot_date)
    products = pd.DataFrame(products_response.json()["products"])[
        ["id", "title", "category", "price", "discountPercentage", "rating", "stock", "brand"]
    ].rename(
        columns={
            "id": "product_id",
            "title": "product_name",
            "discountPercentage": "discount_pct",
        }
    )
    products["snapshot_date"] = snapshot_date
    products["ingested_at"] = pd.Timestamp.now(tz="UTC")

    client = boto3.client(
        "s3",
        endpoint_url=f"http://{setting('MINIO_ENDPOINT', 'localhost:9000')}",
        aws_access_key_id=setting("MINIO_ROOT_USER", "minio"),
        aws_secret_access_key=setting("MINIO_ROOT_PASSWORD", "minio123"),
    )
    bucket = setting("MINIO_BUCKET", "sales-raw")
    if bucket not in [item["Name"] for item in client.list_buckets().get("Buckets", [])]:
        client.create_bucket(Bucket=bucket)

    keys = {}
    for name, frame in {"orders": orders, "order_items": items, "products": products}.items():
        buffer = BytesIO()
        frame.to_parquet(buffer, index=False, compression="snappy")
        key = f"sales/snapshot_date={snapshot_date.isoformat()}/{name}.parquet"
        client.put_object(Bucket=bucket, Key=key, Body=buffer.getvalue())
        keys[name] = key
    return keys
