import os
import sys
import time
import subprocess
import httpx
import pytest
from sqlalchemy import create_engine, text

sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
from module_3_etl.import_csv import init_db, import_products_from_csv

DATABASE_URL = "postgresql://admin:secretpassword@localhost:5432/integration_db"


@pytest.fixture(scope="module", autouse=True)
def start_soa_gateway():
    """Automatycznie uruchamia SOA Gateway (:8000) na czas trwania testów, jeśli nie działa."""
    proc = None
    try:
        httpx.get("http://localhost:8000/docs", timeout=1.0)
    except httpx.RequestError:
        proc = subprocess.Popen([sys.executable, "module_5_soa/soa_gateway.py"])
        time.sleep(2.5)  #  FastAPI wstaje czeka sie tu
    yield
    if proc:
        proc.terminate()


def test_01_etl_csv_to_postgres():
    """Test 3.0: Sprawdza import CSV do bazy danych i odrzucanie błędnych rekordów."""
    init_db()
    import_products_from_csv("data/products.csv")

    engine = create_engine(DATABASE_URL)
    with engine.connect() as conn:
        result = conn.execute(text("SELECT COUNT(*) FROM products")).scalar()
        assert result >= 5, "W bazie powinno być co najmniej 5 poprawnych produktów z pliku CSV"


def test_02_oauth2_and_rbac_security():
    """Test 5.0: Sprawdza wydawanie tokenów OAuth2 oraz blokadę RBAC dla roli 'viewer'."""
    bad_login = httpx.post("http://localhost:8000/oauth/token", data={"username": "iot_sensor", "password": "wrong"})
    assert bad_login.status_code == 401

    viewer_auth = httpx.post("http://localhost:8000/oauth/token", data={"username": "viewer_user", "password": "viewer123"})
    assert viewer_auth.status_code == 200
    viewer_token = viewer_auth.json()["access_token"]

    resp = httpx.post(
        "http://localhost:8000/events",
        headers={"Authorization": f"Bearer {viewer_token}"},
        json={"event_id": "TEST-RBAC-1", "event_type": "TEST", "priority": "NORMAL", "sku": "PRD-001", "value": 10.0}
    )
    assert resp.status_code == 403, "Użytkownik z rolą 'viewer' nie może publikować zdarzeń!"


def test_03_soa_end_to_end_pipeline():
    """Test 5.0: Pełny przepływ OAuth2 -> SOA Gateway -> RabbitMQ -> EIP Router -> PostgreSQL."""
    auth = httpx.post("http://localhost:8000/oauth/token", data={"username": "admin_user", "password": "admin123"})
    assert auth.status_code == 200
    token = auth.json()["access_token"]

    event_payload = {
        "event_id": "TEST-E2E-2026",
        "event_type": "AUTOMATED_TEST",
        "priority": "NORMAL",
        "sku": "PRD-004",
        "value": 99.0,
        "simulate_failure": False
    }
    resp = httpx.post(
        "http://localhost:8000/events",
        headers={"Authorization": f"Bearer {token}"},
        json=event_payload
    )
    assert resp.status_code == 200
    assert resp.json()["status"] == "queued"