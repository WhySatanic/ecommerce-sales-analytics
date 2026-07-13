from datetime import date

from pipeline.extract import normalize_carts


def test_normalize_carts_builds_orders_and_items():
    payload = {
        "carts": [
            {
                "id": 7,
                "userId": 42,
                "total": 120.0,
                "discountedTotal": 102.0,
                "totalProducts": 1,
                "totalQuantity": 2,
                "products": [
                    {
                        "id": 3,
                        "title": "Demo Product",
                        "price": 60.0,
                        "quantity": 2,
                        "total": 120.0,
                        "discountPercentage": 15.0,
                        "discountedTotal": 102.0,
                    },
                    {
                        "id": 3,
                        "title": "Demo Product",
                        "price": 60.0,
                        "quantity": 1,
                        "total": 60.0,
                        "discountPercentage": 15.0,
                        "discountedTotal": 51.0,
                    },
                ],
            }
        ]
    }

    orders, items = normalize_carts(payload, date(2026, 7, 13))

    assert len(orders) == 1
    assert len(items) == 2
    assert orders.loc[0, "net_revenue"] == 102.0
    assert orders.loc[0, "discount_amount"] == 18.0
    assert orders.loc[0, "order_date"] == date(2026, 7, 7)
    assert items.loc[0, "product_name"] == "Demo Product"
    assert items.loc[0, "customer_id"] == 42
    assert items["line_number"].tolist() == [1, 2]
