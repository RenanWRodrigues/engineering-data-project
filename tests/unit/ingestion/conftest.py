import pytest

from shared.config.settings import Settings


@pytest.fixture
def settings() -> Settings:
    """Minimal settings for unit tests — fast retries, local raw path."""
    return Settings(
        http_timeout=5,
        http_max_retries=2,
        http_retry_min_wait=0.1,
        http_retry_max_wait=1.0,
        raw_layer_path="data/test_raw",
        log_level="ERROR",
        log_format="console",
    )


@pytest.fixture
def raw_product() -> dict[str, object]:
    return {
        "id": 1,
        "title": "Fjallraven Backpack",
        "price": 109.95,
        "description": "Backpack for everyday use",
        "category": "men's clothing",
        "image": "https://fakestoreapi.com/img/81fAn.jpg",
        "rating": {"rate": 3.9, "count": 120},
    }


@pytest.fixture
def raw_user() -> dict[str, object]:
    return {
        "id": 1,
        "firstName": "Emily",
        "lastName": "Johnson",
        "email": "emily.johnson@x.dummyjson.com",
        "phone": "+81 965-431-3024",
        "username": "emilys",
        "birthDate": "1996-5-30",
        "address": {
            "address": "626 Main Street",
            "city": "Phoenix",
            "state": "Mississippi",
            "country": "United States",
            "postalCode": "29112",
        },
    }


@pytest.fixture
def raw_cart() -> dict[str, object]:
    return {
        "id": 1,
        "userId": 1,
        "products": [
            {
                "id": 144,
                "title": "Cricket Helmet",
                "price": 49.99,
                "quantity": 4,
                "total": 199.96,
                "discountPercentage": 11.47,
                "discountedTotal": 177.08,
            }
        ],
        "total": 199.96,
        "discountedTotal": 177.08,
        "totalProducts": 1,
        "totalQuantity": 4,
    }


@pytest.fixture
def raw_comment() -> dict[str, object]:
    return {
        "id": 1,
        "body": "This is some awesome thinking!",
        "postId": 212,
        "likes": 9,
        "user": {"id": 26, "username": "Eleanora_Price", "fullName": "Eleanora Price"},
    }


@pytest.fixture
def raw_category() -> dict[str, object]:
    return {
        "id": 1,
        "name": "Clothes",
        "image": "https://i.imgur.com/QkIa5tT.jpeg",
        "creationAt": "2024-01-01T00:00:00.000Z",
        "updatedAt": "2024-01-01T00:00:00.000Z",
    }
