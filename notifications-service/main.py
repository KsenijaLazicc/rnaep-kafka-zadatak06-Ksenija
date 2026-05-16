from fastapi import FastAPI
from typing import List
from models import Notification
from aiokafka import AIOKafkaConsumer
from contextlib import asynccontextmanager
import asyncio, json

@asynccontextmanager
async def lifespan(app: FastAPI):

    consumer = AIOKafkaConsumer(
        "order-confirmed", 
        "product_not_found_events", 
        "out_of_stock_events",
        bootstrap_servers='kafka:9092',
        group_id="notifications-group",
        auto_offset_reset="earliest"
    )
    await consumer.start()
    task = asyncio.create_task(consume(consumer))
    
    yield
    
    task.cancel()
    await consumer.stop()

app = FastAPI(title="Notifications Service", lifespan=lifespan)

notifications_db: List[Notification] = []

async def consume(consumer: AIOKafkaConsumer):
    try:
        async for msg in consumer:
            data = json.loads(msg.value.decode('utf-8'))
            trenutni_topic = msg.topic  

            
            if trenutni_topic in ["product_not_found_events", "out_of_stock_events"]:
               
                order_id = data.get('order_id')
                product_id = data.get('product_id')
                error_reason = data.get('error_reason')
                timestamp = data.get('timestamp')

                
                tekst_notifikacije = f"Narudžbina {order_id} odbijena. Razlog: {error_reason}."
                
                
                notification = Notification(
                    order_id=int(order_id) if order_id.isdigit() else 0, 
                    product_id=int(product_id) if product_id.isdigit() else 0, 
                    message=tekst_notifikacije
                )
                notifications_db.append(notification)

           
                print("\n" + "="*60)
                print(f" [VREME]: {timestamp}")
                print(f" OBAVEŠTENJE ZA KORISNIKA: {tekst_notifikacije}")
                print(f" Proizvod ID: {product_id}")
                print("="*60 + "\n")

            else:
               
                notification = Notification(
                    order_id=data['order_id'], 
                    product_id=data['product_id'], 
                    message=f"Order {data['order_id']} for product {data['product_id']} has been placed."
                )
                notifications_db.append(notification)
                print(f"[NOTIFICATIONS] Uspešno potvrđena narudžbina za ID: {data['order_id']}")

    except asyncio.CancelledError:
        pass

@app.get("/notifications", response_model=List[Notification])
def get_notifications():
    return notifications_db