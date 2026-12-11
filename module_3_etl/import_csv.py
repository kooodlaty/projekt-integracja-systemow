import csv
import os
import logging
from datetime import datetime
from dotenv import load_dotenv
from sqlalchemy import create_engine, Column, Integer, String, Float, DateTime
from sqlalchemy.orm import declarative_base, sessionmaker
from sqlalchemy.exc import SQLAlchemyError

# Konfiguracja logowania zdarzeń
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s"
)

load_dotenv()

# Połączenie z bazą PostgreSQL
DB_USER = os.getenv("POSTGRES_USER", "admin")
DB_PASS = os.getenv("POSTGRES_PASSWORD", "secretpassword")
DB_NAME = os.getenv("POSTGRES_DB", "integration_db")
DATABASE_URL = f"postgresql://{DB_USER}:{DB_PASS}@localhost:5432/{DB_NAME}"

engine = create_engine(DATABASE_URL)
SessionLocal = sessionmaker(bind=engine)
Base = declarative_base()


# Model tabeli w bazie danych (współdzielony też w kolejnych modułach)
class Product(Base):
    __tablename__ = "products"

    id = Column(Integer, primary_key=True, index=True)
    sku = Column(String(50), unique=True, nullable=False, index=True)
    name = Column(String(150), nullable=False)
    category = Column(String(100), nullable=False)
    stock = Column(Integer, nullable=False, default=0)
    price = Column(Float, nullable=False)
    version = Column(Integer, nullable=False, default=1)
    updated_at = Column(DateTime, default=datetime.utcnow, onupdate=datetime.utcnow)


def init_db():
    Base.metadata.create_all(bind=engine)
    logging.info("Tabela 'products' gotowa w bazie PostgreSQL.")


def import_products_from_csv(file_path: str):
    if not os.path.exists(file_path):
        logging.error(f"Nie znaleziono pliku źródłowego: {file_path}")
        return

    session = SessionLocal()
    imported_count = 0
    skipped_count = 0

    try:
        with open(file_path, mode="r", encoding="utf-8") as f:
            reader = csv.DictReader(f)
            for row_num, row in enumerate(reader, start=2):
                try:
                    sku = row["sku"].strip()
                    name = row["name"].strip()
                    category = row["category"].strip()
                    stock = int(row["stock"])
                    price = float(row["price"])

                    if not sku or not name or stock < 0 or price < 0:
                        raise ValueError("Niepoprawne wartości pól (np. ujemny stan lub cena).")

                    # Upsert: jeśli SKU już istnieje, aktualizujemy; jeśli nie - dodajemy
                    existing = session.query(Product).filter_by(sku=sku).first()
                    if existing:
                        existing.name = name
                        existing.category = category
                        existing.stock = stock
                        existing.price = price
                        existing.version += 1
                    else:
                        new_product = Product(
                            sku=sku,
                            name=name,
                            category=category,
                            stock=stock,
                            price=price,
                        )
                        session.add(new_product)

                    session.commit()
                    imported_count += 1
                    logging.info(f"Wiersz {row_num}: Zapisano produkt {sku} ({name})")

                except (ValueError, KeyError) as e:
                    session.rollback()
                    skipped_count += 1
                    logging.warning(f"Wiersz {row_num}: Pominięto błędny rekord ({row}) -> Powód: {e}")

    except SQLAlchemyError as db_err:
        session.rollback()
        logging.error(f"Błąd krytyczny bazy danych: {db_err}")
    finally:
        session.close()
        logging.info(f"=== ZAKOŃCZONO IMPORT | Zaimportowano: {imported_count} | Odrzucono błędnych: {skipped_count} ===")


if __name__ == "__main__":
    init_db()
    import_products_from_csv("data/products.csv")