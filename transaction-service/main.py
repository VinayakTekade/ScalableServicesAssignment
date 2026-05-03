from fastapi import FastAPI, Depends, HTTPException, Header
from pydantic import BaseModel
from sqlalchemy import create_engine, Column, Integer, String, Float, DateTime
from sqlalchemy.orm import declarative_base, sessionmaker, Session
from datetime import datetime
import os
import requests
import pika
import json
from prometheus_fastapi_instrumentator import Instrumentator
from prometheus_client import Counter

DATABASE_URL = os.getenv("DATABASE_URL", "sqlite:///./transactions.db")
ACCOUNT_SERVICE_URL = os.getenv("ACCOUNT_SERVICE_URL", "http://localhost:8002")
RABBITMQ_URL = os.getenv("RABBITMQ_URL", "localhost")

engine = create_engine(DATABASE_URL)
SessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=engine)
Base = declarative_base()

class Transaction(Base):
    __tablename__ = "transactions"
    txn_id = Column(Integer, primary_key=True, index=True)
    account_id = Column(Integer, index=True)
    amount = Column(Float)
    txn_type = Column(String) # DEPOSIT, WITHDRAWAL, TRANSFER
    counterparty = Column(String, nullable=True)
    reference = Column(String, nullable=True)
    created_at = Column(DateTime, default=datetime.utcnow)

class IdempotencyKey(Base):
    __tablename__ = "idempotency_keys"
    id = Column(Integer, primary_key=True)
    key = Column(String, unique=True, index=True)
    response_body = Column(String)

Base.metadata.create_all(bind=engine)

app = FastAPI(title="Transaction Service", version="1.0.0")
Instrumentator().instrument(app).expose(app)

def get_db():
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()

mq_published_total = Counter('mq_messages_published_total', 'Total MQ messages published', ['event_type'])

def publish_event(event_type, payload):
    try:
        connection = pika.BlockingConnection(pika.ConnectionParameters(host=RABBITMQ_URL))
        channel = connection.channel()
        channel.queue_declare(queue='transaction_events', durable=True)
        message = json.dumps({"event": event_type, "payload": payload})
        channel.basic_publish(
            exchange='',
            routing_key='transaction_events',
            body=message,
            properties=pika.BasicProperties(delivery_mode=2)  # persistent message
        )
        connection.close()
        mq_published_total.labels(event_type=event_type).inc()
    except Exception as e:
        print(f"Failed to publish to RabbitMQ: {e}")

class TransferRequest(BaseModel):
    from_account_id: int
    to_account_id: int
    amount: float
    reference: str = ""

@app.post("/transactions/transfer")
def transfer(req: TransferRequest, x_idempotency_key: str = Header(None), db: Session = Depends(get_db)):
    if req.amount > 200000:
        raise HTTPException(status_code=400, detail="Daily transfer limit exceeded (max 2,00,000)")

    if x_idempotency_key:
        existing = db.query(IdempotencyKey).filter(IdempotencyKey.key == x_idempotency_key).first()
        if existing:
            return json.loads(existing.response_body)

    # 1. Debit from source
    resp1 = requests.post(f"{ACCOUNT_SERVICE_URL}/accounts/{req.from_account_id}/update_balance", json={"amount": -req.amount})
    if resp1.status_code != 200:
        raise HTTPException(status_code=400, detail=resp1.json().get("detail", "Failed to debit source account"))

    # 2. Credit to destination
    resp2 = requests.post(f"{ACCOUNT_SERVICE_URL}/accounts/{req.to_account_id}/update_balance", json={"amount": req.amount})
    if resp2.status_code != 200:
        # Rollback debit
        requests.post(f"{ACCOUNT_SERVICE_URL}/accounts/{req.from_account_id}/update_balance", json={"amount": req.amount})
        raise HTTPException(status_code=400, detail="Failed to credit destination account, debit rolled back")

    # 3. Record transactions
    debit_txn = Transaction(account_id=req.from_account_id, amount=-req.amount, txn_type="TRANSFER_OUT", counterparty=str(req.to_account_id), reference=req.reference)
    credit_txn = Transaction(account_id=req.to_account_id, amount=req.amount, txn_type="TRANSFER_IN", counterparty=str(req.from_account_id), reference=req.reference)

    db.add(debit_txn)
    db.add(credit_txn)
    db.commit()

    response_data = {"message": "Transfer successful", "amount": req.amount}

    if x_idempotency_key:
        idemp = IdempotencyKey(key=x_idempotency_key, response_body=json.dumps(response_data))
        db.add(idemp)
        db.commit()

    # 4. Notify async
    if req.amount >= 50000: # High value
        publish_event("HIGH_VALUE_TRANSFER", {"from": req.from_account_id, "to": req.to_account_id, "amount": req.amount})

    return response_data

@app.get("/health")
def health_check():
    return {"status": "healthy"}
