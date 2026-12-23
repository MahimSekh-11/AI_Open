from __future__ import annotations

from datetime import datetime
from typing import Any, Dict, List, Optional

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from app.state_machine import OrderStatus, Role


class LatLng(BaseModel):
    lat: float = Field(..., ge=-90.0, le=90.0)
    lng: float = Field(..., ge=-180.0, le=180.0)


# --- Auth ---
class RegisterRequest(BaseModel):
    email: str = Field(..., min_length=3, max_length=255)
    password: str = Field(..., min_length=6, max_length=128)
    name: str = Field(..., min_length=1, max_length=120)
    role: Role
    # Optional role-specific setup
    lat: Optional[float] = Field(default=None, ge=-90.0, le=90.0)
    lng: Optional[float] = Field(default=None, ge=-180.0, le=180.0)
    rider_capacity: int = Field(default=2, ge=1, le=10)
    restaurant_name: Optional[str] = Field(default=None, max_length=160)

    @field_validator("email")
    @classmethod
    def normalize_email(cls, v: str) -> str:
        value = v.strip().lower()
        if "@" not in value:
            raise ValueError("must be a valid email address")
        return value


class LoginRequest(BaseModel):
    email: str
    password: str

    @field_validator("email")
    @classmethod
    def normalize_email(cls, v: str) -> str:
        return v.strip().lower()


class AuthResponse(BaseModel):
    access_token: str
    token_type: str = "bearer"
    actor_id: str
    user_id: str
    role: Role
    name: str
    email: str


# --- Eval Hooks ---
class EvalActorsRequest(BaseModel):
    riders: int = Field(default=0, ge=0, le=500)
    restaurants: int = Field(default=0, ge=0, le=200)
    customers: int = Field(default=0, ge=0, le=1000)
    near: LatLng
    rider_capacity: int = Field(default=2, ge=1, le=10)


class EvalRiderActor(BaseModel):
    id: str
    token: str
    capacity: int


class EvalSimpleActor(BaseModel):
    id: str
    token: str


class EvalActorsResponse(BaseModel):
    riders: List[EvalRiderActor]
    restaurants: List[EvalSimpleActor]
    customers: List[EvalSimpleActor]


# --- Orders ---
class OrderItemInput(BaseModel):
    model_config = ConfigDict(populate_by_name=True)

    name: str = Field(default="Item", min_length=1, max_length=160)
    quantity: int = Field(default=1, ge=1, le=100, alias="qty")
    unit_price: float = Field(..., ge=0.0, le=100_000.0, alias="price")

    @model_validator(mode="before")
    @classmethod
    def accept_aliases(cls, data: Any) -> Any:
        if isinstance(data, dict):
            d = dict(data)
            if "quantity" in d and "qty" not in d:
                d["qty"] = d["quantity"]
            if "unit_price" in d and "price" not in d:
                d["price"] = d["unit_price"]
            return d
        return data


class CreateOrderRequest(BaseModel):
    restaurant_id: str = Field(..., min_length=1, max_length=64)
    items: List[OrderItemInput] = Field(..., min_length=1, max_length=100)
    delivery_lat: Optional[float] = Field(default=None, ge=-90.0, le=90.0)
    delivery_lng: Optional[float] = Field(default=None, ge=-180.0, le=180.0)
    dropoff: Optional[LatLng] = None
    notes: Optional[str] = Field(default=None, max_length=500)
    apply_delivery_fee: bool = True

    def resolve_dropoff(self, fallback_lat: float, fallback_lng: float) -> tuple[float, float]:
        if self.dropoff is not None:
            return self.dropoff.lat, self.dropoff.lng
        if self.delivery_lat is not None and self.delivery_lng is not None:
            return self.delivery_lat, self.delivery_lng
        # Default slightly offset from restaurant (~400m) for realistic ETA
        return round(fallback_lat + 0.003, 6), round(fallback_lng + 0.003, 6)


class OrderStatusUpdateRequest(BaseModel):
    status: OrderStatus
    reason: Optional[str] = Field(default=None, max_length=300)


# --- Riders & Location ---
class RiderLocationRequest(BaseModel):
    lat: float = Field(..., ge=-90.0, le=90.0)
    lng: float = Field(..., ge=-180.0, le=180.0)
    heading: Optional[float] = Field(default=None, ge=0.0, le=360.0)
    speed_mps: Optional[float] = Field(default=None, ge=0.0, le=60.0)
    timestamp: Optional[datetime] = None


# --- Payments Webhook ---
class PaymentWebhookData(BaseModel):
    order_id: str = Field(..., min_length=1, max_length=64)
    amount: float = Field(..., ge=0.0)
    currency: str = "INR"
    failure_reason: Optional[str] = None


class PaymentWebhookRequest(BaseModel):
    id: str = Field(..., min_length=1, max_length=128)
    type: str = Field(..., min_length=1, max_length=64)
    data: PaymentWebhookData


# --- AI Support ---
class SupportAskRequest(BaseModel):
    order_id: str = Field(..., min_length=1, max_length=64)
    question: Optional[str] = Field(default=None, max_length=1000)
    message: Optional[str] = Field(default=None, max_length=1000)

    @model_validator(mode="after")
    def require_question(self) -> "SupportAskRequest":
        q = (self.question or self.message or "").strip()
        if not q:
            raise ValueError("Either 'question' or 'message' must be provided")
        self.question = q
        return self
