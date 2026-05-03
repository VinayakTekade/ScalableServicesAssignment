from fastapi import FastAPI, Depends, Response
from sqlalchemy import create_engine, Column, Integer, String, DateTime
from sqlalchemy.orm import declarative_base, sessionmaker, Session
from datetime import datetime
import os
import pika
import json
import threading
import time
from prometheus_fastapi_instrumentator import Instrumentator
from prometheus_client import Counter

DATABASE_URL = os.getenv("DATABASE_URL", "sqlite:///./notifications.db")
RABBITMQ_URL = os.getenv("RABBITMQ_URL", "localhost")

engine = create_engine(DATABASE_URL)
SessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=engine)
Base = declarative_base()

class NotificationLog(Base):
    __tablename__ = "notifications_log"
    id = Column(Integer, primary_key=True, index=True)
    event_type = Column(String)
    payload = Column(String)
    status = Column(String, default="SENT")
    created_at = Column(DateTime, default=datetime.utcnow)

Base.metadata.create_all(bind=engine)

app = FastAPI(title="Notification Service", version="1.0.0")
Instrumentator().instrument(app).expose(app)

def get_db():
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()

mq_consumed_total = Counter('mq_messages_consumed_total', 'Total MQ messages consumed', ['event_type'])

rabbitmq_connected: bool = False

def consume():
    global rabbitmq_connected
    retry_delay = 2
    while True:
        try:
            print(f"Connecting to RabbitMQ at {RABBITMQ_URL}...")
            connection = pika.BlockingConnection(pika.ConnectionParameters(
                host=RABBITMQ_URL,
                connection_attempts=5,
                retry_delay=3
            ))
            channel = connection.channel()
            channel.queue_declare(queue='transaction_events', durable=True)
            channel.basic_qos(prefetch_count=1)

            def callback(ch, method, properties, body):
                try:
                    data = json.loads(body)
                    print(f"Received event: {data}")
                    event_type = data.get('event', 'UNKNOWN')
                    db = SessionLocal()
                    log = NotificationLog(event_type=event_type, payload=json.dumps(data.get('payload')))
                    db.add(log)
                    db.commit()
                    db.close()
                    mq_consumed_total.labels(event_type=event_type).inc()
                    ch.basic_ack(delivery_tag=method.delivery_tag)
                except Exception as cb_err:
                    print(f"Callback error: {cb_err}")
                    ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)

            channel.basic_consume(queue='transaction_events', on_message_callback=callback, auto_ack=False)
            print('Waiting for messages...')
            rabbitmq_connected = True
            retry_delay = 2  # reset backoff on successful connect
            channel.start_consuming()
        except Exception as e:
            rabbitmq_connected = False
            print(f"RabbitMQ connection failed: {e}. Retrying in {retry_delay}s...")
            time.sleep(retry_delay)
            retry_delay = min(retry_delay * 2, 30)  # exponential backoff, cap at 30s

@app.on_event("startup")
def startup_event():
    thread = threading.Thread(target=consume)
    thread.daemon = True
    thread.start()

@app.get("/notifications")
def get_notifications(db: Session = Depends(get_db)):
    return db.query(NotificationLog).all()

@app.get("/health")
def health_check(response: Response):
    if rabbitmq_connected:
        return {"status": "healthy", "rabbitmq": "connected"}
    response.status_code = 503
    return {"status": "unhealthy", "rabbitmq": "disconnected"}
