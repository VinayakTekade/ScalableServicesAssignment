from fastapi import FastAPI, Depends, HTTPException
from pydantic import BaseModel
from sqlalchemy import create_engine, Column, Integer, String, Float, DateTime
from sqlalchemy.orm import declarative_base, sessionmaker, Session
from datetime import datetime
import os
import requests
from prometheus_fastapi_instrumentator import Instrumentator

DATABASE_URL = os.getenv("DATABASE_URL", "sqlite:///./accounts.db")
CUSTOMER_SERVICE_URL = os.getenv("CUSTOMER_SERVICE_URL", "http://localhost:8001")
engine = create_engine(DATABASE_URL)
SessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=engine)
Base = declarative_base()

class Account(Base):
    __tablename__ = "accounts"
    account_id = Column(Integer, primary_key=True, index=True)
    customer_id = Column(Integer, index=True)
    customer_name = Column(String) # Replicated read-optimized projection
    account_number = Column(String, unique=True, index=True)
    account_type = Column(String)
    balance = Column(Float, default=0.0)
    currency = Column(String, default="INR")
    status = Column(String, default="ACTIVE")
    created_at = Column(DateTime, default=datetime.utcnow)

Base.metadata.create_all(bind=engine)

app = FastAPI(title="Account Service", version="1.0.0")
Instrumentator().instrument(app).expose(app)

def get_db():
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()

class AccountCreate(BaseModel):
    customer_id: int
    account_number: str
    account_type: str
    initial_balance: float = 0.0

@app.post("/accounts/")
def create_account(account: AccountCreate, db: Session = Depends(get_db)):
    # Fetch customer name from Customer Service to satisfy Read-Optimized projection
    try:
        resp = requests.get(f"{CUSTOMER_SERVICE_URL}/customers/{account.customer_id}")
        if resp.status_code != 200:
            raise HTTPException(status_code=400, detail="Invalid customer_id")
        customer_data = resp.json()
        customer_name = customer_data.get("name")
    except Exception as e:
        # Fallback if service is down for local dev without compose
        customer_name = "Unknown"

    db_account = Account(
        customer_id=account.customer_id,
        customer_name=customer_name,
        account_number=account.account_number,
        account_type=account.account_type,
        balance=account.initial_balance
    )
    db.add(db_account)
    db.commit()
    db.refresh(db_account)
    return db_account

@app.get("/accounts/{account_id}/balance")
def get_balance(account_id: int, db: Session = Depends(get_db)):
    db_account = db.query(Account).filter(Account.account_id == account_id).first()
    if not db_account:
        raise HTTPException(status_code=404, detail="Account not found")
    return {"account_id": account_id, "balance": db_account.balance, "status": db_account.status}

@app.put("/accounts/{account_id}/status")
def update_status(account_id: int, status: str, db: Session = Depends(get_db)):
    db_account = db.query(Account).filter(Account.account_id == account_id).first()
    if not db_account:
        raise HTTPException(status_code=404, detail="Account not found")
    db_account.status = status
    db.commit()
    return {"message": "Status updated"}

class BalanceUpdate(BaseModel):
    amount: float

@app.post("/accounts/{account_id}/update_balance")
def update_balance(account_id: int, payload: BalanceUpdate, db: Session = Depends(get_db)):
    db_account = db.query(Account).filter(Account.account_id == account_id).first()
    if not db_account:
        raise HTTPException(status_code=404, detail="Account not found")
    if db_account.status == "FROZEN":
        raise HTTPException(status_code=400, detail="Account is frozen")

    if db_account.balance + payload.amount < 0:
        raise HTTPException(status_code=400, detail="Insufficient funds")

    db_account.balance += payload.amount
    db.commit()
    return {"account_id": account_id, "new_balance": db_account.balance}

@app.get("/health")
def health_check():
    return {"status": "healthy"}
