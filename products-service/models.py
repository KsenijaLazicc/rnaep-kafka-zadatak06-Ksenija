from pydantic import BaseModel
from datetime import datetime

class Product(BaseModel):
    id: int
    name: str
    price: float
    quantity: int

class OrderErrorEvent(BaseModel):
    order_id: str
    product_id: str
    timestamp: datetime
    error_reason: str