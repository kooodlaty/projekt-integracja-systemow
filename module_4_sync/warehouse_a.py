import os
import logging
import httpx
from datetime import datetime
from typing import Optional
from fastapi import FastAPI, HTTPException, Header, Depends
from pydantic import BaseModel
from sqlalchemy import create_engine, Column, Integer, String, Float, DateTime
from sqlalchemy.orm import declarative_base, sessionmaker

logging.basicConfig(level=logging.INFO, format="%(asctime)s [SYSTEM-A-MAGAZYN] [%(levelname)s] %(message)s")

app = FastAPI(title="System A - Magazyn (Warehouse API)")

# Baza PostgreSQL (wspólna z Modułem 3.0)
DATABASE_URL = "postgresql://admin:secretpassword@localhost:5432/integration_db"
engine = create_engine(DATABASE_URL)
SessionLocal = sessionmaker(bind=engine)
Base = declarative_base()

API_TOKEN = "Bearer token-integracyjny-4-0"
SYSTEM_B_URL = "http://localhost:8002"


class Product(Base):
    __tablename__ = "products"
    id = Column(Integer, primary_key=True, index=True)
    sku = Column(String(50), unique=True, nullable=False, index=True)
    name = Column(String(150), nullable=False)
    category = Column(String(100), nullable=False)
    stock = Column(Integer, nullable=False, default=0)
    price = Column(Float, nullable=False)
    version = Column(Integer, nullable=False, default=1)
    updated_at = Column(DateTime, default=datetime.utcnow)


class SyncUpdatePayload(BaseModel):
    sku: str
    name: str
    category: str
    stock: int
    price: float
    version: int
    source: str = "manual"


def verify_token(authorization: Optional[str] = Header(None)):
    if authorization != API_TOKEN:
        logging.warning("Odrzucono nieautoryzowane żądanie!")
        raise HTTPException(status_code=401, detail="Brak lub niepoprawny token Bearer")


@app.get("/products")
def get_products():
    db = SessionLocal()
    items = db.query(Product).all()
    db.close()
    return items


@app.put("/products/{sku}", dependencies=[Depends(verify_token)])
async def update_product(sku: str, payload: SyncUpdatePayload):
    db = SessionLocal()
    try:
        product = db.query(Product).filter_by(sku=sku).first()
        if not product:
            raise HTTPException(status_code=404, detail=f"Produkt {sku} nie istnieje w Systemie A")

        # DETEKCJA KONFLIKTÓW (wersja przychodząca musi być >= obecnej)
        if payload.version < product.version:
            msg = f"KONFLIKT WERSJI dla {sku}: lokalna v{product.version} > przychodząca v{payload.version}"
            logging.error(msg)
            raise HTTPException(status_code=409, detail=msg)

        product.name = payload.name
        product.category = payload.category
        product.stock = payload.stock
        product.price = payload.price
        product.version = payload.version + 1 if payload.source == "manual" else payload.version
        product.updated_at = datetime.utcnow()
        db.commit()
        db.refresh(product)

        logging.info(f"Zaktualizowano {sku} -> stock={product.stock}, version={product.version} (źródło: {payload.source})")

        # Jeśli zmiana przyszła od użytkownika (nie z pętli synchronizacji), wyślij do Systemu B
        if payload.source != "sync_from_b":
            sync_data = {
                "sku": product.sku,
                "name": product.name,
                "category": product.category,
                "stock": product.stock,
                "price": product.price,
                "version": product.version,
                "source": "sync_from_a"
            }
            try:
                async with httpx.AsyncClient(timeout=3.0) as client:
                    resp = await client.put(
                        f"{SYSTEM_B_URL}/products/{sku}",
                        json=sync_data,
                        headers={"Authorization": API_TOKEN}
                    )
                    if resp.status_code == 200:
                        logging.info(f"Zsynchronizowano {sku} z Systemem B (Sklep).")
                    else:
                        logging.error(f"Błąd synchronizacji z Systemem B: {resp.status_code} {resp.text}")
            except httpx.RequestError as e:
                logging.error(f"Błąd sieciowy przy połączeniu z Systemem B: {e}")

        return {"status": "ok", "system": "System A (Magazyn)", "sku": sku, "stock": product.stock, "version": product.version}
    finally:
        db.close()


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8001)