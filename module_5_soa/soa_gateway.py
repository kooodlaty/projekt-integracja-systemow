import os
import json
import logging
from datetime import datetime, timedelta, timezone
from typing import Optional
import pika
import jwt
from fastapi import FastAPI, HTTPException, Depends, status
from fastapi.security import OAuth2PasswordBearer, OAuth2PasswordRequestForm
from pydantic import BaseModel
from dotenv import load_dotenv

load_dotenv()
logging.basicConfig(level=logging.INFO, format="%(asctime)s [SOA-GATEWAY] [%(levelname)s] %(message)s")

app = FastAPI(title="SOA Gateway - OAuth2 & Event Producer (Moduł 5.0)")

JWT_SECRET = os.getenv("JWT_SECRET", "super_tajny_klucz_do_tokenow_oauth2_2026")
ALGORITHM = "HS256"

oauth2_scheme = OAuth2PasswordBearer(tokenUrl="/oauth/token")

# (RBAC)
USERS_DB = {
    "iot_sensor": {"password": "sensor123", "role": "producer"},
    "admin_user": {"password": "admin123", "role": "admin"},
    "viewer_user": {"password": "viewer123", "role": "viewer"},
}


class IntegrationEvent(BaseModel):
    event_id: str
    event_type: str        # "STOCK_CHANGE", "TEMP_ALERT", "ORDER_CREATED"
    priority: str          # "CRITICAL"  "NORMAL"
    sku: str
    value: float
    simulate_failure: bool = False  # Flaga 


def create_access_token(username: str, role: str):
    expire = datetime.now(timezone.utc) + timedelta(hours=2)
    payload = {"sub": username, "role": role, "exp": expire}
    return jwt.encode(payload, JWT_SECRET, algorithm=ALGORITHM)


def get_current_user(token: str = Depends(oauth2_scheme)):
    try:
        payload = jwt.decode(token, JWT_SECRET, algorithms=[ALGORITHM])
        return {"username": payload["sub"], "role": payload["role"]}
    except jwt.PyJWTError:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Nieprawidłowy lub wygasły token OAuth2",
            headers={"WWW-Authenticate": "Bearer"},
        )


def require_roles(allowed_roles: list[str]):
    def role_checker(user: dict = Depends(get_current_user)):
        if user["role"] not in allowed_roles:
            logging.warning(f"RBAC Odmowa dostępu dla {user['username']} (rola: {user['role']})")
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail=f"Brak uprawnień (RBAC). Wymagana rola: {allowed_roles}, Twoja rola: {user['role']}"
            )
        return user
    return role_checker


def publish_to_rabbitmq(queue_name: str, message: dict):
    credentials = pika.PlainCredentials("guest", "guest")
    connection = pika.BlockingConnection(pika.ConnectionParameters(host="localhost", credentials=credentials))
    channel = connection.channel()
    channel.queue_declare(queue=queue_name, durable=True)
    channel.basic_publish(
        exchange="",
        routing_key=queue_name,
        body=json.dumps(message),
        properties=pika.BasicProperties(delivery_mode=2) 
    )
    connection.close()


# Endpoint OAuth2
@app.post("/oauth/token")
def login_for_access_token(form_data: OAuth2PasswordRequestForm = Depends()):
    user = USERS_DB.get(form_data.username)
    if not user or user["password"] != form_data.password:
        raise HTTPException(status_code=401, detail="Błędny login lub hasło")
    token = create_access_token(form_data.username, user["role"])
    logging.info(f"Wydano token OAuth2 dla '{form_data.username}' (rola: {user['role']})")
    return {"access_token": token, "token_type": "bearer", "role": user["role"]}


# Endpoint 
@app.post("/events")
def publish_event(event: IntegrationEvent, user: dict = Depends(require_roles(["producer", "admin"]))):
    msg = event.model_dump()
    msg["published_by"] = user["username"]
    msg["timestamp"] = datetime.now(timezone.utc).isoformat()

    try:
        publish_to_rabbitmq("incoming_events", msg)
        logging.info(f"Przekazano zdarzenie {event.event_id} (priority={event.priority}) do kolejki 'incoming_events'")
        return {"status": "queued", "queue": "incoming_events", "event_id": event.event_id}
    except Exception as e:
        logging.error(f"Błąd połączenia z brokerem RabbitMQ: {e}")
        raise HTTPException(status_code=503, detail="Broker wiadomości niedostępny")


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)