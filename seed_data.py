import pandas as pd
import os
from sqlalchemy import create_engine
import time

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DATA_DIR = os.path.join(BASE_DIR, "bank_Dataset")

def seed():
    print("Waiting for databases to be fully ready...")
    time.sleep(5) # Give the FastAPI services a moment to run Base.metadata.create_all
    
    print("Seeding Customer DB...")
    cust_engine = create_engine("postgresql://myuser:mypassword@postgres:5432/customer_db")
    cust_df = pd.read_csv(os.path.join(DATA_DIR, "bank_customers.csv"))
    # The csv has columns: customer_id, name, email, phone, kyc_status, created_at
    cust_df.to_sql("customers", cust_engine, if_exists="append", index=False)

    print("Seeding Account DB...")
    acc_engine = create_engine("postgresql://myuser:mypassword@postgres:5432/account_db")
    acc_df = pd.read_csv(os.path.join(DATA_DIR, "bank_accounts.csv"))
    # Join with customers to get customer_name for read-optimization
    acc_df['customer_name'] = "Unknown"  # Simplify for seed
    acc_df.to_sql("accounts", acc_engine, if_exists="append", index=False)

    print("Seeding Transaction DB...")
    txn_engine = create_engine("postgresql://myuser:mypassword@postgres:5432/transaction_db")
    txn_df = pd.read_csv(os.path.join(DATA_DIR, "bank_transactions.csv"))
    txn_df.to_sql("transactions", txn_engine, if_exists="append", index=False)

    print("Seed data loaded successfully into PostgreSQL!")

if __name__ == "__main__":
    seed()
