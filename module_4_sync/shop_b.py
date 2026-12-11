import logging
import httpx
from datetime import datetime
from typing import Optional
from fastapi import FastAPI, HTTPException, Header, Depends
from pydantic import BaseModel
from sqlalchemy import create_engine, Column, Integer, String, Float, DateTime
from sqlalchemy.orm import declarative_base, sessionmaker

logging.basicConfig(level=logging.INFO, format="%(asctime)s [SYSTEM-B-SKLEP] [%(levelname)s] %(message)s")

app = FastAPI(title="System B - Sklep Internetowy (Shop API)")

# Niezależna baza danych Systemu B (SQLite)
DATABASE_URL = "sqlite:///./module_4_sync/shop_b.db"
engine = create_engine(DATABASE_URL, connect_args={"check_same_thread": False})
SessionLocal = sessionmaker(bind=engine)
Base = declarative_base()

API_TOKEN = "Bearer token-integracyjny-4-0"
SYSTEM_A_URL = "http://localhost:8001"


class ShopProduct(Base):
    __tablename__ = "shop_products"
    id = Column(Integer, primary_key=True, index=True)
    sku = Column(String(50), unique=True, nullable=False, index=True)
    name = Column(String(150), nullable=False)
    category = Column(String(100), nullable=False)
    stock = Column(Integer, nullable=False, default=0)
    price = Column(Float, nullable=False)
    version = Column(Integer, nullable=False, default=1)
    updated_at = Column(DateTime, default=datetime.utcnow)


Base.metadata.create_all(bind=engine)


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
        logging.warning("Odrzucono nieautoryzowane żądanie w Sklepie!")
        raise HTTPException(status_code=401, detail="Brak lub niepoprawny token Bearer")


@app.get("/products")
def get_products():
    db = SessionLocal()
    items = db.query(ShopProduct).all()
    db.close()
    return items


@app.put("/products/{sku}", dependencies=[Depends(verify_token)])
async def upsert_or_update_product(sku: str, payload: SyncUpdatePayload):
    db = SessionLocal()
    try:
        product = db.query(ShopProduct).filter_by(sku=sku).first()

        if product:
            # DETEKCJA KONFLIKTÓW
            if payload.version < product.version:
                msg = f"KONFLIKT WERSJI w Sklepie dla {sku}: lokalna v{product.version} > przychodząca v{payload.version}"
                logging.error(msg)
                raise HTTPException(status_code=409, detail=msg)

            product.name = payload.name
            product.category = payload.category
            product.stock = payload.stock
            product.price = payload.price
            product.version = payload.version + 1 if payload.source == "manual" else payload.version
            product.updated_at = datetime.utcnow()
        else:
            # Jeśli produktu jeszcze nie ma w sklepie, tworzymy go (pierwsza synchronizacja)
            product = ShopProduct(
                sku=sku,
                name=payload.name,
                category=payload.category,
                stock=payload.stock,
                price=payload.price,
                version=payload.version
            )
            db.add(product)

        db.commit()
        db.refresh(product)
        logging.info(f"Zapisano w Sklepie {sku} -> stock={product.stock}, version={product.version} (źródło: {payload.source})")

        # Dwustronna synchronizacja: jeśli zmiana wyszła ze Sklepu (np. klient kupił towar), aktualizuj Magazyn A
        if payload.source != "sync_from_a":
            sync_data = {
                "sku": product.sku,
                "name": product.name,
                "category": product.category,
                "stock": product.stock,
                "price": product.price,
                "version": product.version,
                "source": "sync_from_b"
            }
            try:
                async with httpx.AsyncClient(timeout=3.0) as client:
                    resp = await client.put(
                        f"{SYSTEM_A_URL}/products/{sku}",
                        json=sync_data,
                        headers={"Authorization": API_TOKEN}
                    )
                    if resp.status_code == 200:
                        logging.info(f"Zsynchronizowano {sku} ze Sklepu do Magazynu (System A).")
                    else:
                        logging.error(f"Błąd synchronizacji z Magazynem A: {resp.status_code} {resp.text}")
            except httpx.RequestError as e:
                logging.error(f"Błąd sieciowy przy połączeniu z Magazynem A: {e}")

        return {"status": "ok", "system": "System B (Sklep)", "sku": sku, "stock": product.stock, "version": product.version}
    finally:
        db.close()


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8002)