"""
Blissful Abodes Hotel Booking — Cloud-Native Flask Application
--------------------------------------------------------------
Single-file backend integrating:
  - Amazon DynamoDB (Rooms, Bookings + Atomic Date Locks, Users/RBAC, Notifications)
  - Amazon SNS (Automated booking, occupancy, housekeeping, and RBAC notifications)
  - AWS IAM Instance Profile / Boto3 default credential provider chain (NO hardcoded keys)
  - Local Persistent Demo Mode (instance/demo_data.json + simulated SNS delivery)
"""

from __future__ import annotations

import copy
import datetime as dt
import functools
import json
import logging
import os
import re
import secrets
import tempfile
import threading
import uuid
from decimal import Decimal
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from flask import (
    Flask,
    jsonify,
    redirect,
    render_template,
    request,
    session,
    url_for,
)
from werkzeug.security import check_password_hash, generate_password_hash

try:
    from dotenv import load_dotenv

    load_dotenv()
except ImportError:
    pass

try:
    import boto3
    from boto3.dynamodb.conditions import Attr
    from botocore.exceptions import BotoCoreError, ClientError, NoCredentialsError

    BOTO3_AVAILABLE = True
except ImportError:
    BOTO3_AVAILABLE = False
    Attr = None
    BotoCoreError = Exception
    ClientError = Exception
    NoCredentialsError = Exception

# ---------------------------------------------------------------------------
# Paths, Logging & Non-Secret Configuration
# ---------------------------------------------------------------------------

BASE_DIR = Path(__file__).resolve().parent
INSTANCE_DIR = BASE_DIR / "instance"
INSTANCE_DIR.mkdir(parents=True, exist_ok=True)
DEMO_DATA_PATH = INSTANCE_DIR / "demo_data.json"
SECRET_KEY_PATH = INSTANCE_DIR / ".secret_key"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("blissful_abodes")

AWS_REGION = os.environ.get("AWS_REGION", os.environ.get("AWS_DEFAULT_REGION", "us-east-1")).strip()
ROOMS_TABLE = os.environ.get("ROOMS_TABLE", "BlissfulRooms").strip()
BOOKINGS_TABLE = os.environ.get("BOOKINGS_TABLE", "BlissfulBookings").strip()
USERS_TABLE = os.environ.get("USERS_TABLE", "BlissfulUsers").strip()
NOTIFICATIONS_TABLE = os.environ.get("NOTIFICATIONS_TABLE", "BlissfulNotifications").strip()
SNS_TOPIC_ARN = os.environ.get("SNS_TOPIC_ARN", "").strip()
APP_MODE_CONFIG = os.environ.get("APP_MODE", "auto").strip().lower()  # auto | aws | local

TAX_RATE = 0.12
SERVICE_FEE_PER_NIGHT = 18.00
LOCK_PREFIX = "LOCK#"

ROOM_CATEGORIES = ["Standard", "Deluxe", "Suite", "Villa", "Penthouse"]
ROOM_STATUSES = ["available", "occupied", "reserved", "cleaning", "maintenance"]
BOOKING_STATUSES = ["confirmed", "checked_in", "checked_out", "cancelled"]
ACTIVE_BOOKING_STATUSES = {"confirmed", "checked_in"}
USER_ROLES = ["guest", "staff", "admin"]

EMAIL_RE = re.compile(r"^[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}$")


def _load_or_create_secret_key() -> str:
    env_key = os.environ.get("SECRET_KEY", "").strip()
    if env_key:
        return env_key
    if SECRET_KEY_PATH.exists():
        stored = SECRET_KEY_PATH.read_text(encoding="utf-8").strip()
        if stored:
            return stored
    generated = secrets.token_hex(32)
    SECRET_KEY_PATH.write_text(generated, encoding="utf-8")
    return generated


app = Flask(__name__)
app.config["SECRET_KEY"] = _load_or_create_secret_key()
app.config["SESSION_COOKIE_HTTPONLY"] = True
app.config["SESSION_COOKIE_SAMESITE"] = "Lax"
app.config["SESSION_COOKIE_SECURE"] = os.environ.get("SESSION_COOKIE_SECURE", "0") == "1"
app.config["JSON_SORT_KEYS"] = False


# ---------------------------------------------------------------------------
# Utility Helpers
# ---------------------------------------------------------------------------


def utc_now_iso() -> str:
    return dt.datetime.now(dt.timezone.utc).replace(microsecond=0).isoformat()


def today_date() -> dt.date:
    return dt.date.today()


def parse_iso_date(value: Optional[str]) -> Optional[dt.date]:
    if not value or not isinstance(value, str):
        return None
    try:
        return dt.date.fromisoformat(value.strip()[:10])
    except ValueError:
        return None


def date_range_nights(check_in: dt.date, check_out: dt.date) -> List[str]:
    """Return ISO date strings for each occupied night: [check_in, check_out)."""
    days: List[str] = []
    cur = check_in
    while cur < check_out:
        days.append(cur.isoformat())
        cur += dt.timedelta(days=1)
    return days


def dates_overlap(a_in: str, a_out: str, b_in: str, b_out: str) -> bool:
    """True when [a_in, a_out) intersects [b_in, b_out)."""
    return a_in < b_out and a_out > b_in


def sanitize_email(email: Optional[str]) -> str:
    return (email or "").strip().lower()


def validate_email(email: str) -> bool:
    return bool(EMAIL_RE.match(email))


def to_decimal(value: Any) -> Any:
    """Recursively convert floats to Decimal for DynamoDB compatibility."""
    if isinstance(value, bool):
        return value
    if isinstance(value, float):
        return Decimal(str(round(value, 2)))
    if isinstance(value, dict):
        return {k: to_decimal(v) for k, v in value.items()}
    if isinstance(value, list):
        return [to_decimal(v) for v in value]
    return value


def from_decimal(value: Any) -> Any:
    """Recursively convert DynamoDB Decimals back to native int/float."""
    if isinstance(value, Decimal):
        return int(value) if value % 1 == 0 else float(value)
    if isinstance(value, dict):
        return {k: from_decimal(v) for k, v in value.items()}
    if isinstance(value, list):
        return [from_decimal(v) for v in value]
    return value


def compute_pricing(price_per_night: float, nights: int) -> Dict[str, float]:
    room_charge = round(float(price_per_night) * nights, 2)
    service_fee = round(SERVICE_FEE_PER_NIGHT * nights, 2)
    subtotal = round(room_charge + service_fee, 2)
    taxes = round(subtotal * TAX_RATE, 2)
    total = round(subtotal + taxes, 2)
    return {
        "price_per_night": round(float(price_per_night), 2),
        "nights": nights,
        "room_charge": room_charge,
        "service_fee": service_fee,
        "subtotal": subtotal,
        "taxes": taxes,
        "total_price": total,
    }


def public_user(user: Dict[str, Any]) -> Dict[str, Any]:
    """Strip sensitive password hash before returning user objects."""
    return {
        "user_id": user.get("user_id"),
        "email": user.get("email"),
        "full_name": user.get("full_name"),
        "phone": user.get("phone", ""),
        "role": user.get("role", "guest"),
        "is_active": bool(user.get("is_active", True)),
        "created_at": user.get("created_at"),
        "updated_at": user.get("updated_at"),
    }


class ConflictError(Exception):
    """Raised when a room is already booked for overlapping dates."""


class NotFoundError(Exception):
    """Raised when a requested entity does not exist."""


class ValidationError(Exception):
    """Raised when request data violates business rules."""


# ---------------------------------------------------------------------------
# Realistic Seed Data for Blissful Abodes Hotel Booking
# ---------------------------------------------------------------------------


def build_seed_data() -> Dict[str, Any]:
    now = utc_now_iso()
    today = today_date()

    def d(offset: int) -> str:
        return (today + dt.timedelta(days=offset)).isoformat()

    users = [
        {
            "user_id": "USR-ADMIN01",
            "email": "admin@blissfulabodes.com",
            "full_name": "Eleanor Vance",
            "phone": "+1 (805) 555-0101",
            "role": "admin",
            "password_hash": generate_password_hash("Admin@123", method="pbkdf2:sha256"),
            "is_active": True,
            "created_at": now,
            "updated_at": now,
        },
        {
            "user_id": "USR-STAFF01",
            "email": "staff@blissfulabodes.com",
            "full_name": "Marcus Thorne",
            "phone": "+1 (805) 555-0102",
            "role": "staff",
            "password_hash": generate_password_hash("Staff@123", method="pbkdf2:sha256"),
            "is_active": True,
            "created_at": now,
            "updated_at": now,
        },
        {
            "user_id": "USR-GUEST01",
            "email": "guest@blissfulabodes.com",
            "full_name": "Sophia Bennett",
            "phone": "+1 (415) 555-0148",
            "role": "guest",
            "password_hash": generate_password_hash("Guest@123", method="pbkdf2:sha256"),
            "is_active": True,
            "created_at": now,
            "updated_at": now,
        },
        {
            "user_id": "USR-GUEST02",
            "email": "liam.carter@example.com",
            "full_name": "Liam Carter",
            "phone": "+1 (212) 555-0194",
            "role": "guest",
            "password_hash": generate_password_hash("Guest@123", method="pbkdf2:sha256"),
            "is_active": True,
            "created_at": now,
            "updated_at": now,
        },
        {
            "user_id": "USR-GUEST03",
            "email": "maya.lin@example.com",
            "full_name": "Maya Lin",
            "phone": "+1 (206) 555-0167",
            "role": "guest",
            "password_hash": generate_password_hash("Guest@123", method="pbkdf2:sha256"),
            "is_active": True,
            "created_at": now,
            "updated_at": now,
        },
    ]

    rooms = [
        {
            "room_id": "RM-101",
            "room_number": "101",
            "name": "Olive Courtyard Queen",
            "category": "Standard",
            "floor": 1,
            "price_per_night": 185,
            "capacity": 2,
            "bed_type": "1 Queen Bed",
            "size_sqft": 340,
            "status": "available",
            "amenities": ["Garden View", "Rain Shower", "Organic Linens", "High-Speed Wi-Fi", "Espresso Bar", "Smart TV"],
            "description": "Calm alabaster walls open onto our scented olive courtyard, finished with pale oak joinery and botanical bath rituals.",
            "image_url": "/static/images/room-garden.jpg",
            "is_featured": False,
            "updated_at": now,
        },
        {
            "room_id": "RM-102",
            "room_number": "102",
            "name": "Garden Veranda Room",
            "category": "Standard",
            "floor": 1,
            "price_per_night": 205,
            "capacity": 2,
            "bed_type": "1 Queen Bed",
            "size_sqft": 365,
            "status": "occupied",
            "amenities": ["Private Patio", "Garden View", "Rain Shower", "Organic Linens", "High-Speed Wi-Fi", "Artisan Minibar"],
            "description": "Step directly from linen-draped French doors onto a sunlit herb terrace designed for slow mornings and coastal breezes.",
            "image_url": "/static/images/room-garden.jpg",
            "is_featured": True,
            "updated_at": now,
        },
        {
            "room_id": "RM-103",
            "room_number": "103",
            "name": "Botanical Twin Sanctuary",
            "category": "Standard",
            "floor": 1,
            "price_per_night": 195,
            "capacity": 2,
            "bed_type": "2 Twin XL Beds",
            "size_sqft": 380,
            "status": "cleaning",
            "amenities": ["Courtyard View", "Workspace Desk", "Rain Shower", "High-Speed Wi-Fi", "Espresso Bar", "Yoga Mat"],
            "description": "Thoughtfully configured for companions seeking serene comfort, featuring two tailored twin beds and tranquil courtyard light.",
            "image_url": "/static/images/room-garden.jpg",
            "is_featured": False,
            "updated_at": now,
        },
        {
            "room_id": "RM-201",
            "room_number": "201",
            "name": "Sunlit Terrace King",
            "category": "Deluxe",
            "floor": 2,
            "price_per_night": 295,
            "capacity": 2,
            "bed_type": "1 King Bed",
            "size_sqft": 460,
            "status": "available",
            "amenities": ["Ocean Terrace", "Soaking Tub", "King Bed", "High-Speed Wi-Fi", "Artisan Minibar", "Nespresso Bar"],
            "description": "Elevated coastal serenity with warm travertine stone underfoot and a furnished terrace angled toward the golden horizon.",
            "image_url": "/static/images/room-deluxe.jpg",
            "is_featured": True,
            "updated_at": now,
        },
        {
            "room_id": "RM-202",
            "room_number": "202",
            "name": "Azure Horizon Deluxe",
            "category": "Deluxe",
            "floor": 2,
            "price_per_night": 320,
            "capacity": 3,
            "bed_type": "1 King + Daybed",
            "size_sqft": 495,
            "status": "reserved",
            "amenities": ["Panoramic Sea View", "Private Balcony", "Soaking Tub", "Daybed Lounge", "High-Speed Wi-Fi", "Robes & Slippers"],
            "description": "Floor-to-ceiling glass frames uninterrupted sea views alongside a custom walnut daybed ideal for an extra guest or quiet reading.",
            "image_url": "/static/images/room-deluxe.jpg",
            "is_featured": False,
            "updated_at": now,
        },
        {
            "room_id": "RM-203",
            "room_number": "203",
            "name": "Driftwood Corner King",
            "category": "Deluxe",
            "floor": 2,
            "price_per_night": 310,
            "capacity": 2,
            "bed_type": "1 King Bed",
            "size_sqft": 480,
            "status": "available",
            "amenities": ["Corner Balcony", "Ocean View", "Rain Shower", "Turndown Service", "High-Speed Wi-Fi", "Sound System"],
            "description": "Dual-aspect corner glazing fills this peaceful retreat with natural coastal daylight from sunrise to twilight.",
            "image_url": "/static/images/room-deluxe.jpg",
            "is_featured": False,
            "updated_at": now,
        },
        {
            "room_id": "RM-301",
            "room_number": "301",
            "name": "Arched Botanical Suite",
            "category": "Suite",
            "floor": 3,
            "price_per_night": 445,
            "capacity": 4,
            "bed_type": "1 King + Sofa Bed",
            "size_sqft": 680,
            "status": "occupied",
            "amenities": ["Separate Lounge", "Ocean Balcony", "Soaking Tub", "Private Dining", "High-Speed Wi-Fi", "Butler Pantry"],
            "description": "A sculpted plaster archway divides the inviting boucle-furnished salon from an expansive bedroom crafted for unhurried stays.",
            "image_url": "/static/images/room-suite.jpg",
            "is_featured": True,
            "updated_at": now,
        },
        {
            "room_id": "RM-302",
            "room_number": "302",
            "name": "Verbena Executive Suite",
            "category": "Suite",
            "floor": 3,
            "price_per_night": 475,
            "capacity": 4,
            "bed_type": "1 King + Lounge",
            "size_sqft": 720,
            "status": "available",
            "amenities": ["Executive Desk", "Separate Lounge", "Walk-In Closet", "Soaking Tub", "Espresso Bar", "Priority Check-In"],
            "description": "Designed for restorative escapes and quiet work alike, blending bespoke oak cabinetry with panoramic coastal light.",
            "image_url": "/static/images/room-suite.jpg",
            "is_featured": False,
            "updated_at": now,
        },
        {
            "room_id": "RM-303",
            "room_number": "303",
            "name": "Coastal Atelier Suite",
            "category": "Suite",
            "floor": 3,
            "price_per_night": 460,
            "capacity": 3,
            "bed_type": "1 King Bed",
            "size_sqft": 650,
            "status": "maintenance",
            "amenities": ["Art Collection", "Private Terrace", "Double Vanity", "Rain Shower", "Wine Cooler", "High-Speed Wi-Fi"],
            "description": "Curated ceramic works and linen textiles define this gallery-calm suite currently undergoing seasonal brass refinishing.",
            "image_url": "/static/images/room-suite.jpg",
            "is_featured": False,
            "updated_at": now,
        },
        {
            "room_id": "RM-401",
            "room_number": "401",
            "name": "Emerald Plunge Pool Villa",
            "category": "Villa",
            "floor": 4,
            "price_per_night": 760,
            "capacity": 4,
            "bed_type": "1 King + 1 Queen",
            "size_sqft": 1150,
            "status": "available",
            "amenities": ["Private Plunge Pool", "Teak Sun Deck", "Outdoor Shower", "Dedicated Concierge", "Full Bar", "Complimentary Breakfast"],
            "description": "Completely secluded behind limestone garden walls with a heated emerald plunge pool and seamless indoor-outdoor living.",
            "image_url": "/static/images/room-villa.jpg",
            "is_featured": True,
            "updated_at": now,
        },
        {
            "room_id": "RM-402",
            "room_number": "402",
            "name": "Sanctuary Lagoon Villa",
            "category": "Villa",
            "floor": 4,
            "price_per_night": 810,
            "capacity": 6,
            "bed_type": "2 King Beds",
            "size_sqft": 1320,
            "status": "reserved",
            "amenities": ["Private Plunge Pool", "Cabana Dining", "Kitchenette", "Outdoor Shower", "Dedicated Concierge", "Airport Transfer"],
            "description": "Two generous master pavilions frame a mirror-still courtyard pool ideal for family retreats and milestone celebrations.",
            "image_url": "/static/images/room-villa.jpg",
            "is_featured": False,
            "updated_at": now,
        },
        {
            "room_id": "RM-403",
            "room_number": "403",
            "name": "Presidential Sky Penthouse",
            "category": "Penthouse",
            "floor": 4,
            "price_per_night": 1180,
            "capacity": 4,
            "bed_type": "1 Emperor King Bed",
            "size_sqft": 1680,
            "status": "available",
            "amenities": ["360° Ocean Views", "Travertine Fireplace", "Sculptural Tub", "Private Elevator", "Private Chef Dining", "VIP Transfers"],
            "description": "Our crown jewel perched above the shoreline: double-height timber ceilings, a sculptural soaking tub, and twilight sky terraces.",
            "image_url": "/static/images/room-penthouse.jpg",
            "is_featured": True,
            "updated_at": now,
        },
    ]

    def mk_booking(
        bid: str,
        code: str,
        user: Dict[str, Any],
        room: Dict[str, Any],
        ci: str,
        co: str,
        guests: int,
        status: str,
        requests_text: str = "",
    ) -> Dict[str, Any]:
        nights = (parse_iso_date(co) - parse_iso_date(ci)).days
        pricing = compute_pricing(room["price_per_night"], nights)
        return {
            "booking_id": bid,
            "confirmation_code": code,
            "user_id": user["user_id"],
            "guest_name": user["full_name"],
            "guest_email": user["email"],
            "guest_phone": user["phone"],
            "room_id": room["room_id"],
            "room_number": room["room_number"],
            "room_name": room["name"],
            "room_category": room["category"],
            "room_image": room["image_url"],
            "check_in": ci,
            "check_out": co,
            "nights": nights,
            "guests_count": guests,
            "price_per_night": pricing["price_per_night"],
            "service_fee": pricing["service_fee"],
            "subtotal": pricing["subtotal"],
            "taxes": pricing["taxes"],
            "total_price": pricing["total_price"],
            "special_requests": requests_text,
            "status": status,
            "created_at": now,
            "updated_at": now,
            "checked_in_at": now if status in ("checked_in", "checked_out") else None,
            "checked_out_at": now if status == "checked_out" else None,
            "cancelled_at": now if status == "cancelled" else None,
        }

    bookings = [
        mk_booking(
            "BK-DEMO-1001",
            "BA-8421",
            users[2],
            rooms[3],
            d(4),
            d(7),
            2,
            "confirmed",
            "Late evening arrival around 8 PM; champagne on terrace if possible.",
        ),
        mk_booking(
            "BK-DEMO-1002",
            "BA-8419",
            users[3],
            rooms[1],
            d(-2),
            d(0),
            2,
            "checked_in",
            "Hypoallergenic pillows requested.",
        ),
        mk_booking(
            "BK-DEMO-1003",
            "BA-8415",
            users[4],
            rooms[6],
            d(-1),
            d(2),
            3,
            "checked_in",
            "Celebrating anniversary — quiet high-floor preference.",
        ),
        mk_booking(
            "BK-DEMO-1004",
            "BA-8425",
            users[3],
            rooms[4],
            d(0),
            d(3),
            2,
            "confirmed",
            "Early check-in requested for noon arrival.",
        ),
        mk_booking(
            "BK-DEMO-1005",
            "BA-8429",
            users[4],
            rooms[10],
            d(2),
            d(6),
            4,
            "confirmed",
            "Airport SUV transfer for four guests.",
        ),
        mk_booking(
            "BK-DEMO-1006",
            "BA-8390",
            users[2],
            rooms[0],
            d(-12),
            d(-9),
            2,
            "checked_out",
            "Quiet garden-facing room.",
        ),
        mk_booking(
            "BK-DEMO-1007",
            "BA-8394",
            users[3],
            rooms[9],
            d(-20),
            d(-17),
            3,
            "checked_out",
            "Heated pool ready on arrival.",
        ),
        mk_booking(
            "BK-DEMO-1008",
            "BA-8402",
            users[2],
            rooms[7],
            d(10),
            d(12),
            2,
            "cancelled",
            "Schedule changed — rebooking for later in the month.",
        ),
    ]

    notifications = [
        {
            "notification_id": "NTF-DEMO-01",
            "event_type": "BOOKING_CREATED",
            "subject": "Reservation Confirmed — BA-8421 (Room 201)",
            "message": f"Dear Sophia Bennett, your stay in Sunlit Terrace King (Room 201) from {d(4)} to {d(7)} is confirmed. Confirmation Code: BA-8421.",
            "recipient_email": users[2]["email"],
            "recipient_role": "guest",
            "related_id": "BK-DEMO-1001",
            "topic_arn": SNS_TOPIC_ARN or "local:sns:blissful-abodes-notifications",
            "message_id": "sim-sns-8421-init",
            "delivery_mode": "local_simulation",
            "status": "simulated",
            "created_at": now,
        },
        {
            "notification_id": "NTF-DEMO-02",
            "event_type": "GUEST_CHECKED_IN",
            "subject": "Check-In Completed — Room 301 (Maya Lin)",
            "message": "Front desk checked in Maya Lin into Arched Botanical Suite (Room 301). Live occupancy matrix updated to OCCUPIED.",
            "recipient_email": users[4]["email"],
            "recipient_role": "staff",
            "related_id": "BK-DEMO-1003",
            "topic_arn": SNS_TOPIC_ARN or "local:sns:blissful-abodes-notifications",
            "message_id": "sim-sns-8415-checkin",
            "delivery_mode": "local_simulation",
            "status": "simulated",
            "created_at": now,
        },
        {
            "notification_id": "NTF-DEMO-03",
            "event_type": "ROOM_STATUS_CHANGED",
            "subject": "Housekeeping Alert — Room 303 Maintenance",
            "message": "Room 303 (Coastal Atelier Suite) marked as MAINTENANCE for seasonal brass fixture refinishing. Hidden from new bookings.",
            "recipient_email": users[0]["email"],
            "recipient_role": "staff",
            "related_id": "RM-303",
            "topic_arn": SNS_TOPIC_ARN or "local:sns:blissful-abodes-notifications",
            "message_id": "sim-sns-rm303-maint",
            "delivery_mode": "local_simulation",
            "status": "simulated",
            "created_at": now,
        },
        {
            "notification_id": "NTF-DEMO-04",
            "event_type": "ROLE_UPDATED",
            "subject": "RBAC Audit — Staff Role Provisioned",
            "message": "Administrator Eleanor Vance verified Front Desk role permissions for Marcus Thorne in BlissfulUsers.",
            "recipient_email": users[1]["email"],
            "recipient_role": "admin",
            "related_id": "USR-STAFF01",
            "topic_arn": SNS_TOPIC_ARN or "local:sns:blissful-abodes-notifications",
            "message_id": "sim-sns-rbac-staff01",
            "delivery_mode": "local_simulation",
            "status": "simulated",
            "created_at": now,
        },
    ]

    return {
        "rooms": rooms,
        "bookings": bookings,
        "users": users,
        "notifications": notifications,
    }


# ---------------------------------------------------------------------------
# Storage Layer: Local Demo Repository (JSON) & AWS DynamoDB Repository
# ---------------------------------------------------------------------------


class LocalDemoRepository:
    """Thread-safe persistent JSON datastore stored under instance/demo_data.json."""

    mode = "local"

    def __init__(self, path: Path) -> None:
        self.path = path
        self._lock = threading.RLock()
        self._data: Dict[str, List[Dict[str, Any]]] = {}
        self._load_or_seed()

    def _load_or_seed(self) -> None:
        with self._lock:
            if self.path.exists():
                try:
                    raw = json.loads(self.path.read_text(encoding="utf-8"))
                    if all(k in raw for k in ("rooms", "bookings", "users", "notifications")):
                        self._data = raw
                        logger.info("Loaded persistent demo data from %s", self.path)
                        return
                except (json.JSONDecodeError, OSError) as exc:
                    logger.warning("Corrupt demo_data.json (%s); regenerating seed data.", exc)
            self._data = build_seed_data()
            self._save()
            logger.info("Seeded new local demo dataset at %s", self.path)

    def _save(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        fd, tmp_name = tempfile.mkstemp(dir=str(self.path.parent), prefix="demo_", suffix=".tmp")
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as fh:
                json.dump(self._data, fh, indent=2)
                fh.flush()
                os.fsync(fh.fileno())
            os.replace(tmp_name, self.path)
        finally:
            if os.path.exists(tmp_name):
                try:
                    os.remove(tmp_name)
                except OSError:
                    pass

    # --- Rooms ---
    def list_rooms(self) -> List[Dict[str, Any]]:
        with self._lock:
            return sorted(copy.deepcopy(self._data["rooms"]), key=lambda r: (int(r["floor"]), r["room_number"]))

    def get_room(self, room_id: str) -> Optional[Dict[str, Any]]:
        with self._lock:
            for room in self._data["rooms"]:
                if room["room_id"] == room_id:
                    return copy.deepcopy(room)
            return None

    def put_room(self, room: Dict[str, Any]) -> Dict[str, Any]:
        with self._lock:
            self._data["rooms"] = [r for r in self._data["rooms"] if r["room_id"] != room["room_id"]]
            self._data["rooms"].append(copy.deepcopy(room))
            self._save()
            return copy.deepcopy(room)

    def update_room_status(self, room_id: str, status: str) -> Dict[str, Any]:
        with self._lock:
            for room in self._data["rooms"]:
                if room["room_id"] == room_id:
                    room["status"] = status
                    room["updated_at"] = utc_now_iso()
                    self._save()
                    return copy.deepcopy(room)
            raise NotFoundError(f"Room {room_id} not found.")

    def delete_room(self, room_id: str) -> None:
        with self._lock:
            before = len(self._data["rooms"])
            self._data["rooms"] = [r for r in self._data["rooms"] if r["room_id"] != room_id]
            if len(self._data["rooms"]) == before:
                raise NotFoundError(f"Room {room_id} not found.")
            self._save()

    # --- Users ---
    def list_users(self) -> List[Dict[str, Any]]:
        with self._lock:
            return sorted(copy.deepcopy(self._data["users"]), key=lambda u: u.get("created_at", ""), reverse=True)

    def get_user(self, user_id: str) -> Optional[Dict[str, Any]]:
        with self._lock:
            for u in self._data["users"]:
                if u["user_id"] == user_id:
                    return copy.deepcopy(u)
            return None

    def get_user_by_email(self, email: str) -> Optional[Dict[str, Any]]:
        target = sanitize_email(email)
        with self._lock:
            for u in self._data["users"]:
                if sanitize_email(u.get("email")) == target:
                    return copy.deepcopy(u)
            return None

    def put_user(self, user: Dict[str, Any]) -> Dict[str, Any]:
        with self._lock:
            self._data["users"] = [u for u in self._data["users"] if u["user_id"] != user["user_id"]]
            self._data["users"].append(copy.deepcopy(user))
            self._save()
            return copy.deepcopy(user)

    # --- Bookings ---
    def list_bookings(self) -> List[Dict[str, Any]]:
        with self._lock:
            return sorted(copy.deepcopy(self._data["bookings"]), key=lambda b: b.get("created_at", ""), reverse=True)

    def get_booking(self, booking_id: str) -> Optional[Dict[str, Any]]:
        with self._lock:
            for b in self._data["bookings"]:
                if b["booking_id"] == booking_id:
                    return copy.deepcopy(b)
            return None

    def create_booking_atomic(self, booking: Dict[str, Any]) -> Dict[str, Any]:
        with self._lock:
            for existing in self._data["bookings"]:
                if (
                    existing["room_id"] == booking["room_id"]
                    and existing["status"] in ACTIVE_BOOKING_STATUSES
                    and dates_overlap(existing["check_in"], existing["check_out"], booking["check_in"], booking["check_out"])
                ):
                    raise ConflictError(
                        f"Room {booking['room_number']} is already reserved from {existing['check_in']} to {existing['check_out']}."
                    )
            self._data["bookings"].append(copy.deepcopy(booking))
            self._save()
            return copy.deepcopy(booking)

    def update_booking_atomic(
        self,
        old_booking: Dict[str, Any],
        new_booking: Dict[str, Any],
        check_conflicts: bool = True,
    ) -> Dict[str, Any]:
        with self._lock:
            if check_conflicts and new_booking["status"] in ACTIVE_BOOKING_STATUSES:
                for existing in self._data["bookings"]:
                    if existing["booking_id"] == old_booking["booking_id"]:
                        continue
                    if (
                        existing["room_id"] == new_booking["room_id"]
                        and existing["status"] in ACTIVE_BOOKING_STATUSES
                        and dates_overlap(
                            existing["check_in"],
                            existing["check_out"],
                            new_booking["check_in"],
                            new_booking["check_out"],
                        )
                    ):
                        raise ConflictError(
                            f"Room {new_booking['room_number']} is already reserved from {existing['check_in']} to {existing['check_out']}."
                        )
            self._data["bookings"] = [
                copy.deepcopy(new_booking) if b["booking_id"] == old_booking["booking_id"] else b
                for b in self._data["bookings"]
            ]
            self._save()
            return copy.deepcopy(new_booking)

    # --- Notifications ---
    def list_notifications(self) -> List[Dict[str, Any]]:
        with self._lock:
            return sorted(copy.deepcopy(self._data["notifications"]), key=lambda n: n.get("created_at", ""), reverse=True)

    def put_notification(self, notif: Dict[str, Any]) -> Dict[str, Any]:
        with self._lock:
            self._data["notifications"].insert(0, copy.deepcopy(notif))
            # Keep last 250 alerts in local demo file
            self._data["notifications"] = self._data["notifications"][:250]
            self._save()
            return copy.deepcopy(notif)

    def health(self) -> Dict[str, Any]:
        return {
            "backend": "local_demo_json",
            "storage_path": "instance/demo_data.json",
            "counts": {
                "rooms": len(self._data["rooms"]),
                "bookings": len(self._data["bookings"]),
                "users": len(self._data["users"]),
                "notifications": len(self._data["notifications"]),
            },
        }


class DynamoDBRepository:
    """
    Production AWS DynamoDB repository using Boto3's default credential chain
    (IAM Instance Profile on EC2). Uses TransactWriteItems with night-lock items
    (`LOCK#<room_id>#<YYYY-MM-DD>`) inside BlissfulBookings to prevent overbooking.
    """

    mode = "aws"

    def __init__(self, region: str) -> None:
        if not BOTO3_AVAILABLE:
            raise RuntimeError("boto3 is not installed.")
        self.region = region
        self.session = boto3.Session(region_name=region)
        self.dynamodb = self.session.resource("dynamodb", region_name=region)
        self.client = self.session.client("dynamodb", region_name=region)
        self.rooms_tbl = self.dynamodb.Table(ROOMS_TABLE)
        self.bookings_tbl = self.dynamodb.Table(BOOKINGS_TABLE)
        self.users_tbl = self.dynamodb.Table(USERS_TABLE)
        self.notifications_tbl = self.dynamodb.Table(NOTIFICATIONS_TABLE)
        self._verify_tables()
        self._ensure_seeded_if_empty()

    def _verify_tables(self) -> None:
        for name in (ROOMS_TABLE, BOOKINGS_TABLE, USERS_TABLE, NOTIFICATIONS_TABLE):
            self.client.describe_table(TableName=name)
        logger.info("Verified all 4 DynamoDB tables in region %s.", self.region)

    def _scan_all(self, table: Any, filter_expr: Any = None) -> List[Dict[str, Any]]:
        kwargs: Dict[str, Any] = {}
        if filter_expr is not None:
            kwargs["FilterExpression"] = filter_expr
        items: List[Dict[str, Any]] = []
        while True:
            resp = table.scan(**kwargs)
            items.extend(from_decimal(i) for i in resp.get("Items", []))
            last_key = resp.get("LastEvaluatedKey")
            if not last_key:
                break
            kwargs["ExclusiveStartKey"] = last_key
        return items

    def _ensure_seeded_if_empty(self) -> None:
        """Bootstrap initial rooms/users into fresh DynamoDB tables if completely empty."""
        try:
            existing_rooms = self.rooms_tbl.scan(Limit=1).get("Items", [])
            existing_users = self.users_tbl.scan(Limit=1).get("Items", [])
            if existing_rooms or existing_users:
                return
            seed = build_seed_data()
            with self.users_tbl.batch_writer() as batch:
                for u in seed["users"]:
                    batch.put_item(Item=to_decimal(u))
            with self.rooms_tbl.batch_writer() as batch:
                for r in seed["rooms"]:
                    batch.put_item(Item=to_decimal(r))
            for b in seed["bookings"]:
                try:
                    self.create_booking_atomic(b)
                except ConflictError:
                    pass
            with self.notifications_tbl.batch_writer() as batch:
                for n in seed["notifications"]:
                    batch.put_item(Item=to_decimal(n))
            logger.info("Bootstrapped initial Blissful Abodes sample data into DynamoDB.")
        except Exception as exc:
            logger.warning("Skipped DynamoDB auto-seed: %s", exc)

    def _serializer(self, item: Dict[str, Any]) -> Dict[str, Any]:
        from boto3.dynamodb.types import TypeSerializer

        serializer = TypeSerializer()
        return {k: serializer.serialize(v) for k, v in to_decimal(item).items()}

    # --- Rooms ---
    def list_rooms(self) -> List[Dict[str, Any]]:
        rooms = self._scan_all(self.rooms_tbl)
        return sorted(rooms, key=lambda r: (int(r.get("floor", 1)), str(r.get("room_number", ""))))

    def get_room(self, room_id: str) -> Optional[Dict[str, Any]]:
        resp = self.rooms_tbl.get_item(Key={"room_id": room_id})
        item = resp.get("Item")
        return from_decimal(item) if item else None

    def put_room(self, room: Dict[str, Any]) -> Dict[str, Any]:
        self.rooms_tbl.put_item(Item=to_decimal(room))
        return copy.deepcopy(room)

    def update_room_status(self, room_id: str, status: str) -> Dict[str, Any]:
        try:
            resp = self.rooms_tbl.update_item(
                Key={"room_id": room_id},
                UpdateExpression="SET #s = :s, updated_at = :u",
                ExpressionAttributeNames={"#s": "status"},
                ExpressionAttributeValues={":s": status, ":u": utc_now_iso()},
                ConditionExpression="attribute_exists(room_id)",
                ReturnValues="ALL_NEW",
            )
            return from_decimal(resp["Attributes"])
        except ClientError as exc:
            if exc.response["Error"]["Code"] == "ConditionalCheckFailedException":
                raise NotFoundError(f"Room {room_id} not found.")
            raise

    def delete_room(self, room_id: str) -> None:
        try:
            self.rooms_tbl.delete_item(
                Key={"room_id": room_id},
                ConditionExpression="attribute_exists(room_id)",
            )
        except ClientError as exc:
            if exc.response["Error"]["Code"] == "ConditionalCheckFailedException":
                raise NotFoundError(f"Room {room_id} not found.")
            raise

    # --- Users ---
    def list_users(self) -> List[Dict[str, Any]]:
        return sorted(self._scan_all(self.users_tbl), key=lambda u: u.get("created_at", ""), reverse=True)

    def get_user(self, user_id: str) -> Optional[Dict[str, Any]]:
        resp = self.users_tbl.get_item(Key={"user_id": user_id})
        item = resp.get("Item")
        return from_decimal(item) if item else None

    def get_user_by_email(self, email: str) -> Optional[Dict[str, Any]]:
        target = sanitize_email(email)
        items = self._scan_all(self.users_tbl, filter_expr=Attr("email").eq(target))
        return items[0] if items else None

    def put_user(self, user: Dict[str, Any]) -> Dict[str, Any]:
        self.users_tbl.put_item(Item=to_decimal(user))
        return copy.deepcopy(user)

    # --- Bookings (with DynamoDB TransactWriteItems atomic night locks) ---
    def list_bookings(self) -> List[Dict[str, Any]]:
        all_items = self._scan_all(self.bookings_tbl)
        bookings = [i for i in all_items if not str(i.get("booking_id", "")).startswith(LOCK_PREFIX)]
        return sorted(bookings, key=lambda b: b.get("created_at", ""), reverse=True)

    def get_booking(self, booking_id: str) -> Optional[Dict[str, Any]]:
        if booking_id.startswith(LOCK_PREFIX):
            return None
        resp = self.bookings_tbl.get_item(Key={"booking_id": booking_id})
        item = resp.get("Item")
        return from_decimal(item) if item else None

    def _lock_key(self, room_id: str, night_iso: str) -> str:
        return f"{LOCK_PREFIX}{room_id}#{night_iso}"

    def create_booking_atomic(self, booking: Dict[str, Any]) -> Dict[str, Any]:
        ci = parse_iso_date(booking["check_in"])
        co = parse_iso_date(booking["check_out"])
        nights = date_range_nights(ci, co)

        # DynamoDB transactions support up to 100 items per call; use direct checks for very long stays
        if booking["status"] in ACTIVE_BOOKING_STATUSES and len(nights) <= 90:
            transact_items = [
                {
                    "Put": {
                        "TableName": BOOKINGS_TABLE,
                        "Item": self._serializer(booking),
                        "ConditionExpression": "attribute_not_exists(booking_id)",
                    }
                }
            ]
            for night in nights:
                transact_items.append(
                    {
                        "Put": {
                            "TableName": BOOKINGS_TABLE,
                            "Item": self._serializer(
                                {
                                    "booking_id": self._lock_key(booking["room_id"], night),
                                    "owner_booking_id": booking["booking_id"],
                                    "room_id": booking["room_id"],
                                    "night": night,
                                    "created_at": utc_now_iso(),
                                }
                            ),
                            "ConditionExpression": "attribute_not_exists(booking_id)",
                        }
                    }
                )
            try:
                self.client.transact_write_items(TransactItems=transact_items)
                return copy.deepcopy(booking)
            except ClientError as exc:
                if exc.response["Error"]["Code"] == "TransactionCanceledException":
                    raise ConflictError(
                        f"Room {booking['room_number']} is already reserved for one or more nights in that range."
                    )
                raise

        # Fallback for >90-night stays or historical records
        self.bookings_tbl.put_item(Item=to_decimal(booking))
        return copy.deepcopy(booking)

    def update_booking_atomic(
        self,
        old_booking: Dict[str, Any],
        new_booking: Dict[str, Any],
        check_conflicts: bool = True,
    ) -> Dict[str, Any]:
        old_active = old_booking["status"] in ACTIVE_BOOKING_STATUSES
        new_active = new_booking["status"] in ACTIVE_BOOKING_STATUSES

        old_nights = set()
        if old_active:
            old_nights = {
                (old_booking["room_id"], n)
                for n in date_range_nights(
                    parse_iso_date(old_booking["check_in"]),
                    parse_iso_date(old_booking["check_out"]),
                )
            }

        new_nights = set()
        if new_active:
            new_nights = {
                (new_booking["room_id"], n)
                for n in date_range_nights(
                    parse_iso_date(new_booking["check_in"]),
                    parse_iso_date(new_booking["check_out"]),
                )
            }

        to_release = old_nights - new_nights
        to_acquire = new_nights - old_nights if check_conflicts else set()

        total_ops = 1 + len(to_release) + len(to_acquire)
        if total_ops <= 95:
            transact_items: List[Dict[str, Any]] = [
                {
                    "Put": {
                        "TableName": BOOKINGS_TABLE,
                        "Item": self._serializer(new_booking),
                    }
                }
            ]
            for rid, night in to_release:
                transact_items.append(
                    {
                        "Delete": {
                            "TableName": BOOKINGS_TABLE,
                            "Key": self._serializer({"booking_id": self._lock_key(rid, night)}),
                        }
                    }
                )
            for rid, night in to_acquire:
                transact_items.append(
                    {
                        "Put": {
                            "TableName": BOOKINGS_TABLE,
                            "Item": self._serializer(
                                {
                                    "booking_id": self._lock_key(rid, night),
                                    "owner_booking_id": new_booking["booking_id"],
                                    "room_id": rid,
                                    "night": night,
                                    "created_at": utc_now_iso(),
                                }
                            ),
                            "ConditionExpression": "attribute_not_exists(booking_id)",
                        }
                    }
                )
            try:
                self.client.transact_write_items(TransactItems=transact_items)
                return copy.deepcopy(new_booking)
            except ClientError as exc:
                if exc.response["Error"]["Code"] == "TransactionCanceledException":
                    raise ConflictError(
                        f"Room {new_booking['room_number']} is already reserved for one or more requested nights."
                    )
                raise

        self.bookings_tbl.put_item(Item=to_decimal(new_booking))
        return copy.deepcopy(new_booking)

    # --- Notifications ---
    def list_notifications(self) -> List[Dict[str, Any]]:
        return sorted(self._scan_all(self.notifications_tbl), key=lambda n: n.get("created_at", ""), reverse=True)

    def put_notification(self, notif: Dict[str, Any]) -> Dict[str, Any]:
        self.notifications_tbl.put_item(Item=to_decimal(notif))
        return copy.deepcopy(notif)

    def health(self) -> Dict[str, Any]:
        return {
            "backend": "aws_dynamodb",
            "region": self.region,
            "tables": {
                "rooms": ROOMS_TABLE,
                "bookings": BOOKINGS_TABLE,
                "users": USERS_TABLE,
                "notifications": NOTIFICATIONS_TABLE,
            },
        }


# ---------------------------------------------------------------------------
# Notification Service: Amazon SNS & Local Simulation
# ---------------------------------------------------------------------------


class NotificationService:
    def __init__(self, repo: Any, use_aws_sns: bool, region: str, topic_arn: str) -> None:
        self.repo = repo
        self.use_aws_sns = bool(use_aws_sns and BOTO3_AVAILABLE and topic_arn)
        self.region = region
        self.topic_arn = topic_arn
        self._sns_client = None
        if self.use_aws_sns:
            self._sns_client = boto3.client("sns", region_name=region)

    def dispatch(
        self,
        event_type: str,
        subject: str,
        message: str,
        recipient_email: str = "all@blissfulabodes.com",
        recipient_role: str = "guest",
        related_id: str = "",
    ) -> Dict[str, Any]:
        notif_id = f"NTF-{uuid.uuid4().hex[:10].upper()}"
        delivery_mode = "local_simulation"
        status = "simulated"
        message_id = f"sim-sns-{uuid.uuid4().hex[:12]}"
        topic_ref = self.topic_arn or "local:sns:blissful-abodes-notifications"

        if self.use_aws_sns and self._sns_client is not None:
            try:
                resp = self._sns_client.publish(
                    TopicArn=self.topic_arn,
                    Subject=subject[:100],
                    Message=message,
                    MessageAttributes={
                        "event_type": {"DataType": "String", "StringValue": event_type},
                        "recipient_role": {"DataType": "String", "StringValue": recipient_role},
                    },
                )
                message_id = resp.get("MessageId", message_id)
                delivery_mode = "aws_sns"
                status = "sent"
                logger.info("Published SNS event %s (%s) to %s", event_type, message_id, self.topic_arn)
            except (ClientError, BotoCoreError, NoCredentialsError) as exc:
                delivery_mode = "aws_sns"
                status = "failed"
                message_id = f"err-{uuid.uuid4().hex[:8]}"
                logger.error("SNS publish failed for %s: %s", event_type, exc)
        else:
            logger.info("[SNS SIMULATED] %s | %s | To: %s", event_type, subject, recipient_email)

        record = {
            "notification_id": notif_id,
            "event_type": event_type,
            "subject": subject,
            "message": message,
            "recipient_email": recipient_email,
            "recipient_role": recipient_role,
            "related_id": related_id,
            "topic_arn": topic_ref,
            "message_id": message_id,
            "delivery_mode": delivery_mode,
            "status": status,
            "created_at": utc_now_iso(),
        }
        try:
            self.repo.put_notification(record)
        except Exception as exc:
            logger.error("Failed to persist notification log: %s", exc)
        return record


def initialize_services() -> Tuple[Any, NotificationService, str]:
    """
    Initialize storage and notification services respecting APP_MODE:
      - local: always local JSON + simulated SNS
      - aws:   strictly AWS DynamoDB + SNS (fails loudly if unreachable)
      - auto:  try AWS via default IAM chain; gracefully fall back to local demo mode
    """
    if APP_MODE_CONFIG == "local":
        repo = LocalDemoRepository(DEMO_DATA_PATH)
        return repo, NotificationService(repo, False, AWS_REGION, SNS_TOPIC_ARN), "Forced via APP_MODE=local"

    if APP_MODE_CONFIG in ("aws", "auto") and BOTO3_AVAILABLE:
        try:
            # Verify credentials exist via default provider chain (IAM Role / env / shared profile)
            sts = boto3.client("sts", region_name=AWS_REGION)
            sts.get_caller_identity()
            repo = DynamoDBRepository(AWS_REGION)
            notifier = NotificationService(repo, bool(SNS_TOPIC_ARN), AWS_REGION, SNS_TOPIC_ARN)
            return repo, notifier, "Connected to AWS DynamoDB via default IAM credential chain"
        except (NoCredentialsError, ClientError, BotoCoreError, Exception) as exc:
            if APP_MODE_CONFIG == "aws":
                raise RuntimeError(
                    f"APP_MODE=aws requested, but AWS DynamoDB initialization failed: {exc}"
                ) from exc
            reason = f"AWS unavailable ({type(exc).__name__}); running persistent Local Demo Mode"
            logger.info(reason)
            repo = LocalDemoRepository(DEMO_DATA_PATH)
            return repo, NotificationService(repo, False, AWS_REGION, SNS_TOPIC_ARN), reason

    repo = LocalDemoRepository(DEMO_DATA_PATH)
    return repo, NotificationService(repo, False, AWS_REGION, SNS_TOPIC_ARN), "Boto3 unavailable; running Local Demo Mode"


repo, notifier, MODE_REASON = initialize_services()


# ---------------------------------------------------------------------------
# Authentication & Role-Based Access Control (RBAC) Helpers
# ---------------------------------------------------------------------------


def current_user() -> Optional[Dict[str, Any]]:
    uid = session.get("user_id")
    if not uid:
        return None
    try:
        user = repo.get_user(uid)
    except Exception as exc:
        logger.error("Failed to fetch session user %s: %s", uid, exc)
        return None
    if not user or not user.get("is_active", True):
        session.clear()
        return None
    return user


def login_required_api(fn):
    @functools.wraps(fn)
    def wrapper(*args, **kwargs):
        user = current_user()
        if not user:
            return jsonify({"error": "Authentication required. Please sign in to continue."}), 401
        return fn(*args, **kwargs)

    return wrapper


def role_required_api(*roles: str):
    def decorator(fn):
        @functools.wraps(fn)
        def wrapper(*args, **kwargs):
            user = current_user()
            if not user:
                return jsonify({"error": "Authentication required. Please sign in."}), 401
            if user.get("role") not in roles:
                return jsonify({"error": f"Forbidden. Requires role: {', '.join(roles)}."}), 403
            return fn(*args, **kwargs)

        return wrapper

    return decorator


def page_role_required(*roles: str):
    def decorator(fn):
        @functools.wraps(fn)
        def wrapper(*args, **kwargs):
            user = current_user()
            if not user:
                return redirect(url_for("login_page", next=request.path))
            if roles and user.get("role") not in roles:
                return (
                    render_template(
                        "error.html",
                        code=403,
                        title="Access Restricted",
                        message=f"This console requires {' or '.join(r.title() for r in roles)} privileges. Your current role is {user.get('role', 'guest').title()}.",
                    ),
                    403,
                )
            return fn(*args, **kwargs)

        return wrapper

    return decorator


@app.context_processor
def inject_template_globals():
    user = current_user()
    return {
        "active_user": public_user(user) if user else None,
        "app_mode": repo.mode,
        "aws_region": AWS_REGION,
        "sns_live": notifier.use_aws_sns,
        "room_categories": ROOM_CATEGORIES,
        "room_statuses": ROOM_STATUSES,
        "current_year": dt.date.today().year,
    }


# ---------------------------------------------------------------------------
# Room Availability & Analytics Helpers
# ---------------------------------------------------------------------------


def is_room_available_for_dates(
    room: Dict[str, Any],
    bookings: List[Dict[str, Any]],
    check_in: Optional[str],
    check_out: Optional[str],
    exclude_booking_id: Optional[str] = None,
) -> Tuple[bool, str]:
    """Check maintenance/date conflicts and return (available, reason)."""
    if room.get("status") == "maintenance":
        return False, "Under maintenance"
    if check_in and check_out:
        for b in bookings:
            if exclude_booking_id and b.get("booking_id") == exclude_booking_id:
                continue
            if (
                b.get("room_id") == room.get("room_id")
                and b.get("status") in ACTIVE_BOOKING_STATUSES
                and dates_overlap(b["check_in"], b["check_out"], check_in, check_out)
            ):
                return False, f"Reserved {b['check_in']} to {b['check_out']}"
        return True, "Available for your dates"
    if room.get("status") == "occupied":
        return False, "Currently occupied"
    if room.get("status") == "cleaning":
        return True, "Ready soon (housekeeping)"
    if room.get("status") == "reserved":
        return True, "Reserved soon — check dates"
    return True, "Available now"


def compute_occupancy_summary(rooms: List[Dict[str, Any]], bookings: List[Dict[str, Any]]) -> Dict[str, Any]:
    today_iso = today_date().isoformat()
    total_rooms = len(rooms)
    counts = {s: 0 for s in ROOM_STATUSES}
    for r in rooms:
        st = r.get("status", "available")
        counts[st] = counts.get(st, 0) + 1

    active_revenue = sum(
        float(b.get("total_price", 0))
        for b in bookings
        if b.get("status") in ("confirmed", "checked_in", "checked_out")
    )
    arrivals_today = sum(1 for b in bookings if b.get("status") == "confirmed" and b.get("check_in") == today_iso)
    departures_today = sum(1 for b in bookings if b.get("status") == "checked_in" and b.get("check_out") <= today_iso)
    in_house = sum(1 for b in bookings if b.get("status") == "checked_in")
    occupancy_rate = round(((counts["occupied"] + counts["reserved"]) / total_rooms) * 100, 1) if total_rooms else 0.0

    return {
        "total_rooms": total_rooms,
        "available": counts["available"],
        "occupied": counts["occupied"],
        "reserved": counts["reserved"],
        "cleaning": counts["cleaning"],
        "maintenance": counts["maintenance"],
        "occupancy_rate": occupancy_rate,
        "arrivals_today": arrivals_today,
        "departures_today": departures_today,
        "in_house": in_house,
        "total_revenue": round(active_revenue, 2),
    }


def validate_booking_dates(check_in_str: Optional[str], check_out_str: Optional[str], allow_past_start: bool = False) -> Tuple[dt.date, dt.date, int]:
    ci = parse_iso_date(check_in_str)
    co = parse_iso_date(check_out_str)
    if not ci or not co:
        raise ValidationError("Please provide valid check-in and check-out dates (YYYY-MM-DD).")
    if not allow_past_start and ci < today_date():
        raise ValidationError("Check-in date cannot be in the past.")
    if co <= ci:
        raise ValidationError("Check-out date must be at least one night after check-in.")
    nights = (co - ci).days
    if nights > 60:
        raise ValidationError("Maximum online stay length is 60 nights. Please contact our concierge for extended stays.")
    return ci, co, nights


# ---------------------------------------------------------------------------
# Error Handlers
# ---------------------------------------------------------------------------


@app.errorhandler(404)
def handle_404(exc):
    if request.path.startswith("/api/"):
        return jsonify({"error": "API endpoint not found."}), 404
    return (
        render_template(
            "error.html",
            code=404,
            title="Page Not Found",
            message="The room or sanctuary page you are looking for could not be located.",
        ),
        404,
    )


@app.errorhandler(500)
def handle_500(exc):
    logger.exception("Unhandled server error: %s", exc)
    if request.path.startswith("/api/"):
        return jsonify({"error": "An unexpected server error occurred."}), 500
    return (
        render_template(
            "error.html",
            code=500,
            title="Unexpected Interruption",
            message="Our hospitality service encountered an issue. Please try again in a moment.",
        ),
        500,
    )


# ---------------------------------------------------------------------------
# Frontend Page Routes
# ---------------------------------------------------------------------------


@app.route("/")
def index():
    rooms = repo.list_rooms()
    bookings = repo.list_bookings()
    summary = compute_occupancy_summary(rooms, bookings)
    featured = [r for r in rooms if r.get("is_featured")][:4]
    if len(featured) < 4:
        featured = rooms[:4]
    default_ci = (today_date() + dt.timedelta(days=2)).isoformat()
    default_co = (today_date() + dt.timedelta(days=5)).isoformat()
    return render_template(
        "index.html",
        featured_rooms=featured,
        summary=summary,
        default_ci=default_ci,
        default_co=default_co,
    )


@app.route("/rooms")
def rooms_page():
    default_ci = request.args.get("check_in", "")
    default_co = request.args.get("check_out", "")
    default_guests = request.args.get("guests", "2")
    default_cat = request.args.get("category", "")
    return render_template(
        "rooms.html",
        default_ci=default_ci,
        default_co=default_co,
        default_guests=default_guests,
        default_cat=default_cat,
    )


@app.route("/rooms/<room_id>")
def room_detail_page(room_id: str):
    room = repo.get_room(room_id)
    if not room:
        return (
            render_template(
                "error.html",
                code=404,
                title="Suite Not Found",
                message="The requested suite is no longer part of our live inventory.",
            ),
            404,
        )
    all_rooms = repo.list_rooms()
    related = [r for r in all_rooms if r["room_id"] != room_id and r["category"] == room["category"]][:3]
    if len(related) < 3:
        related += [r for r in all_rooms if r["room_id"] != room_id and r not in related][: 3 - len(related)]
    default_ci = request.args.get("check_in") or (today_date() + dt.timedelta(days=2)).isoformat()
    default_co = request.args.get("check_out") or (today_date() + dt.timedelta(days=5)).isoformat()
    return render_template(
        "room_detail.html",
        room=room,
        related_rooms=related,
        default_ci=default_ci,
        default_co=default_co,
    )


@app.route("/bookings")
@page_role_required("guest", "staff", "admin")
def bookings_page():
    return render_template("bookings.html")


@app.route("/staff")
@page_role_required("staff", "admin")
def staff_page():
    return render_template("staff.html")


@app.route("/admin")
@page_role_required("admin")
def admin_page():
    return render_template("admin.html")


@app.route("/login")
def login_page():
    if current_user():
        role = current_user()["role"]
        if role == "admin":
            return redirect(url_for("admin_page"))
        if role == "staff":
            return redirect(url_for("staff_page"))
        return redirect(url_for("bookings_page"))
    return render_template("login.html", next_url=request.args.get("next", ""))


# ---------------------------------------------------------------------------
# Health & Overview APIs
# ---------------------------------------------------------------------------


@app.route("/api/health")
def api_health():
    return jsonify(
        {
            "status": "ok",
            "app": "Blissful Abodes Hotel Booking",
            "mode": repo.mode,
            "mode_reason": MODE_REASON,
            "aws_region": AWS_REGION,
            "sns_mode": "aws_sns" if notifier.use_aws_sns else "local_simulation",
            "sns_topic_arn": SNS_TOPIC_ARN if SNS_TOPIC_ARN else "not-configured (local simulation)",
            "storage": repo.health(),
            "boto3_installed": BOTO3_AVAILABLE,
            "timestamp": utc_now_iso(),
        }
    )


@app.route("/api/overview")
def api_overview():
    rooms = repo.list_rooms()
    bookings = repo.list_bookings()
    summary = compute_occupancy_summary(rooms, bookings)
    return jsonify(
        {
            "summary": summary,
            "featured_rooms": [r for r in rooms if r.get("is_featured")][:4],
            "mode": repo.mode,
        }
    )


# ---------------------------------------------------------------------------
# Authentication APIs
# ---------------------------------------------------------------------------


@app.route("/api/auth/register", methods=["POST"])
def api_register():
    payload = request.get_json(silent=True) or {}
    full_name = (payload.get("full_name") or "").strip()
    email = sanitize_email(payload.get("email"))
    phone = (payload.get("phone") or "").strip()
    password = payload.get("password") or ""

    if len(full_name) < 2:
        return jsonify({"error": "Please enter your full name."}), 400
    if not validate_email(email):
        return jsonify({"error": "Please enter a valid email address."}), 400
    if len(password) < 6:
        return jsonify({"error": "Password must be at least 6 characters long."}), 400

    if repo.get_user_by_email(email):
        return jsonify({"error": "An account with this email already exists."}), 409

    now = utc_now_iso()
    user = {
        "user_id": f"USR-{uuid.uuid4().hex[:8].upper()}",
        "email": email,
        "full_name": full_name,
        "phone": phone,
        "role": "guest",  # Self-registration always defaults to least-privilege guest role
        "password_hash": generate_password_hash(password, method="pbkdf2:sha256"),
        "is_active": True,
        "created_at": now,
        "updated_at": now,
    }
    try:
        repo.put_user(user)
    except (ClientError, BotoCoreError) as exc:
        logger.error("DynamoDB error during register: %s", exc)
        return jsonify({"error": "Database service error while creating account."}), 503

    session["user_id"] = user["user_id"]
    notifier.dispatch(
        event_type="USER_REGISTERED",
        subject=f"Welcome to Blissful Abodes — {full_name}",
        message=f"Guest account created for {full_name} ({email}) with standard Guest role.",
        recipient_email=email,
        recipient_role="guest",
        related_id=user["user_id"],
    )
    return jsonify({"message": "Account created successfully.", "user": public_user(user)}), 201


@app.route("/api/auth/login", methods=["POST"])
def api_login():
    payload = request.get_json(silent=True) or {}
    email = sanitize_email(payload.get("email"))
    password = payload.get("password") or ""

    if not email or not password:
        return jsonify({"error": "Email and password are required."}), 400

    user = repo.get_user_by_email(email)
    if not user or not check_password_hash(user.get("password_hash", ""), password):
        return jsonify({"error": "Invalid email or password."}), 401
    if not user.get("is_active", True):
        return jsonify({"error": "This account has been suspended by an administrator."}), 403

    session.clear()
    session["user_id"] = user["user_id"]
    return jsonify({"message": f"Welcome back, {user['full_name']}.", "user": public_user(user)})


@app.route("/api/auth/logout", methods=["POST"])
def api_logout():
    session.clear()
    return jsonify({"message": "You have been signed out."})


@app.route("/api/auth/me")
def api_me():
    user = current_user()
    if not user:
        return jsonify({"authenticated": False, "user": None})
    return jsonify({"authenticated": True, "user": public_user(user)})


# ---------------------------------------------------------------------------
# Rooms CRUD & Live Availability APIs
# ---------------------------------------------------------------------------


@app.route("/api/rooms", methods=["GET"])
def api_list_rooms():
    rooms = repo.list_rooms()
    bookings = repo.list_bookings()

    check_in_raw = request.args.get("check_in", "").strip()
    check_out_raw = request.args.get("check_out", "").strip()
    ci = parse_iso_date(check_in_raw) if check_in_raw else None
    co = parse_iso_date(check_out_raw) if check_out_raw else None
    if (check_in_raw or check_out_raw) and (not ci or not co or co <= ci):
        return jsonify({"error": "Check-out date must be after check-in date."}), 400

    ci_iso = ci.isoformat() if ci else None
    co_iso = co.isoformat() if co else None

    category = request.args.get("category", "").strip()
    status_filter = request.args.get("status", "").strip().lower()
    available_only = request.args.get("available_only", "0") == "1"
    search_q = request.args.get("q", "").strip().lower()
    sort_by = request.args.get("sort", "floor").strip()

    try:
        min_guests = int(request.args.get("guests", "0") or 0)
    except ValueError:
        min_guests = 0
    try:
        max_price = float(request.args.get("max_price", "0") or 0)
    except ValueError:
        max_price = 0

    results: List[Dict[str, Any]] = []
    for room in rooms:
        available, reason = is_room_available_for_dates(room, bookings, ci_iso, co_iso)
        enriched = dict(room)
        enriched["is_available_for_dates"] = available
        enriched["availability_note"] = reason

        if category and category.lower() != "all" and room.get("category", "").lower() != category.lower():
            continue
        if status_filter and status_filter != "all" and room.get("status", "").lower() != status_filter:
            continue
        if min_guests > 0 and int(room.get("capacity", 0)) < min_guests:
            continue
        if max_price > 0 and float(room.get("price_per_night", 0)) > max_price:
            continue
        if available_only and not available:
            continue
        if search_q:
            blob = " ".join(
                [
                    str(room.get("room_number", "")),
                    str(room.get("name", "")),
                    str(room.get("category", "")),
                    str(room.get("description", "")),
                    " ".join(room.get("amenities", [])),
                ]
            ).lower()
            if search_q not in blob:
                continue
        results.append(enriched)

    if sort_by == "price_asc":
        results.sort(key=lambda r: float(r.get("price_per_night", 0)))
    elif sort_by == "price_desc":
        results.sort(key=lambda r: float(r.get("price_per_night", 0)), reverse=True)
    elif sort_by == "capacity_desc":
        results.sort(key=lambda r: int(r.get("capacity", 0)), reverse=True)
    else:
        results.sort(key=lambda r: (int(r.get("floor", 1)), str(r.get("room_number", ""))))

    return jsonify(
        {
            "rooms": results,
            "total": len(results),
            "check_in": ci_iso,
            "check_out": co_iso,
        }
    )


@app.route("/api/rooms/<room_id>", methods=["GET"])
def api_get_room(room_id: str):
    room = repo.get_room(room_id)
    if not room:
        return jsonify({"error": "Room not found."}), 404
    bookings = repo.list_bookings()
    today_iso = today_date().isoformat()
    booked_ranges = [
        {"check_in": b["check_in"], "check_out": b["check_out"], "status": b["status"]}
        for b in bookings
        if b.get("room_id") == room_id
        and b.get("status") in ACTIVE_BOOKING_STATUSES
        and b.get("check_out", "") >= today_iso
    ]
    booked_ranges.sort(key=lambda x: x["check_in"])
    enriched = dict(room)
    enriched["booked_ranges"] = booked_ranges
    return jsonify({"room": enriched})


@app.route("/api/rooms", methods=["POST"])
@role_required_api("admin")
def api_create_room():
    payload = request.get_json(silent=True) or {}
    room_number = str(payload.get("room_number") or "").strip()
    name = (payload.get("name") or "").strip()
    category = (payload.get("category") or "Deluxe").strip()

    if not room_number or not name:
        return jsonify({"error": "Room number and room name are required."}), 400
    if category not in ROOM_CATEGORIES:
        return jsonify({"error": f"Category must be one of: {', '.join(ROOM_CATEGORIES)}."}), 400

    try:
        floor = max(1, int(payload.get("floor", 1)))
        price = float(payload.get("price_per_night", 0))
        capacity = max(1, int(payload.get("capacity", 2)))
        size_sqft = max(100, int(payload.get("size_sqft", 380)))
    except (TypeError, ValueError):
        return jsonify({"error": "Floor, price, capacity, and square footage must be valid numbers."}), 400

    if price <= 0:
        return jsonify({"error": "Price per night must be greater than zero."}), 400

    status = (payload.get("status") or "available").strip().lower()
    if status not in ROOM_STATUSES:
        status = "available"

    room_id = f"RM-{room_number.upper().replace(' ', '')}"
    if repo.get_room(room_id):
        return jsonify({"error": f"Room {room_number} already exists ({room_id})."}), 409

    amenities_raw = payload.get("amenities", [])
    if isinstance(amenities_raw, str):
        amenities = [a.strip() for a in amenities_raw.split(",") if a.strip()]
    else:
        amenities = [str(a).strip() for a in amenities_raw if str(a).strip()]

    default_images = {
        "Standard": "/static/images/room-garden.jpg",
        "Deluxe": "/static/images/room-deluxe.jpg",
        "Suite": "/static/images/room-suite.jpg",
        "Villa": "/static/images/room-villa.jpg",
        "Penthouse": "/static/images/room-penthouse.jpg",
    }

    room = {
        "room_id": room_id,
        "room_number": room_number,
        "name": name,
        "category": category,
        "floor": floor,
        "price_per_night": round(price, 2),
        "capacity": capacity,
        "bed_type": (payload.get("bed_type") or "1 King Bed").strip(),
        "size_sqft": size_sqft,
        "status": status,
        "amenities": amenities or ["High-Speed Wi-Fi", "Organic Linens", "Rain Shower"],
        "description": (payload.get("description") or "Serene boutique sanctuary crafted with warm natural materials.").strip(),
        "image_url": (payload.get("image_url") or default_images.get(category, "/static/images/room-deluxe.jpg")).strip(),
        "is_featured": bool(payload.get("is_featured", False)),
        "updated_at": utc_now_iso(),
    }
    repo.put_room(room)
    notifier.dispatch(
        event_type="ROOM_CREATED",
        subject=f"New Suite Added — Room {room_number} ({category})",
        message=f"Administrator added {name} (Room {room_number}, Floor {floor}) at ${price:.2f}/night.",
        recipient_email=current_user()["email"],
        recipient_role="admin",
        related_id=room_id,
    )
    return jsonify({"message": f"Room {room_number} created.", "room": room}), 201


@app.route("/api/rooms/<room_id>", methods=["PUT"])
@role_required_api("admin")
def api_update_room(room_id: str):
    existing = repo.get_room(room_id)
    if not existing:
        return jsonify({"error": "Room not found."}), 404

    payload = request.get_json(silent=True) or {}
    updated = dict(existing)

    if "name" in payload and str(payload["name"]).strip():
        updated["name"] = str(payload["name"]).strip()
    if "category" in payload:
        if payload["category"] not in ROOM_CATEGORIES:
            return jsonify({"error": f"Category must be one of: {', '.join(ROOM_CATEGORIES)}."}), 400
        updated["category"] = payload["category"]
    if "status" in payload:
        st = str(payload["status"]).strip().lower()
        if st not in ROOM_STATUSES:
            return jsonify({"error": f"Status must be one of: {', '.join(ROOM_STATUSES)}."}), 400
        updated["status"] = st
    for field, conv in (("floor", int), ("capacity", int), ("size_sqft", int), ("price_per_night", float)):
        if field in payload:
            try:
                val = conv(payload[field])
                if val <= 0:
                    return jsonify({"error": f"{field} must be positive."}), 400
                updated[field] = round(val, 2) if field == "price_per_night" else val
            except (TypeError, ValueError):
                return jsonify({"error": f"Invalid numeric value for {field}."}), 400
    if "bed_type" in payload:
        updated["bed_type"] = str(payload["bed_type"]).strip() or existing["bed_type"]
    if "description" in payload:
        updated["description"] = str(payload["description"]).strip()
    if "image_url" in payload and str(payload["image_url"]).strip():
        updated["image_url"] = str(payload["image_url"]).strip()
    if "is_featured" in payload:
        updated["is_featured"] = bool(payload["is_featured"])
    if "amenities" in payload:
        raw = payload["amenities"]
        if isinstance(raw, str):
            updated["amenities"] = [a.strip() for a in raw.split(",") if a.strip()]
        elif isinstance(raw, list):
            updated["amenities"] = [str(a).strip() for a in raw if str(a).strip()]

    updated["updated_at"] = utc_now_iso()
    repo.put_room(updated)
    return jsonify({"message": f"Room {updated['room_number']} updated.", "room": updated})


@app.route("/api/rooms/<room_id>/status", methods=["PATCH"])
@role_required_api("staff", "admin")
def api_update_room_status(room_id: str):
    payload = request.get_json(silent=True) or {}
    new_status = str(payload.get("status") or "").strip().lower()
    note = str(payload.get("note") or "").strip()

    if new_status not in ROOM_STATUSES:
        return jsonify({"error": f"Invalid status. Choose from: {', '.join(ROOM_STATUSES)}."}), 400

    try:
        updated = repo.update_room_status(room_id, new_status)
    except NotFoundError as exc:
        return jsonify({"error": str(exc)}), 404

    actor = current_user()
    msg = (
        f"{actor['full_name']} ({actor['role'].title()}) updated Room {updated['room_number']} "
        f"({updated['name']}) status to {new_status.upper()}."
    )
    if note:
        msg += f" Note: {note}"

    notif = notifier.dispatch(
        event_type="ROOM_STATUS_CHANGED",
        subject=f"Room {updated['room_number']} Marked {new_status.upper()}",
        message=msg,
        recipient_email=actor["email"],
        recipient_role="staff",
        related_id=room_id,
    )
    return jsonify(
        {
            "message": f"Room {updated['room_number']} status updated to {new_status}.",
            "room": updated,
            "notification": notif,
        }
    )


@app.route("/api/rooms/<room_id>", methods=["DELETE"])
@role_required_api("admin")
def api_delete_room(room_id: str):
    bookings = repo.list_bookings()
    active = [b for b in bookings if b.get("room_id") == room_id and b.get("status") in ACTIVE_BOOKING_STATUSES]
    if active:
        return (
            jsonify(
                {
                    "error": f"Cannot delete room with {len(active)} active reservation(s). Cancel or check out bookings first."
                }
            ),
            409,
        )
    try:
        repo.delete_room(room_id)
    except NotFoundError as exc:
        return jsonify({"error": str(exc)}), 404
    return jsonify({"message": f"Room {room_id} deleted from inventory."})


# ---------------------------------------------------------------------------
# Bookings CRUD, Anti-Overbooking & Front Desk Lifecycle APIs
# ---------------------------------------------------------------------------


@app.route("/api/bookings", methods=["GET"])
@login_required_api
def api_list_bookings():
    user = current_user()
    bookings = repo.list_bookings()
    status_filter = request.args.get("status", "").strip().lower()
    search_q = request.args.get("q", "").strip().lower()

    if user["role"] == "guest":
        bookings = [b for b in bookings if b.get("user_id") == user["user_id"]]

    if status_filter and status_filter != "all":
        bookings = [b for b in bookings if b.get("status") == status_filter]
    if search_q:
        bookings = [
            b
            for b in bookings
            if search_q in " ".join(
                [
                    str(b.get("confirmation_code", "")),
                    str(b.get("guest_name", "")),
                    str(b.get("guest_email", "")),
                    str(b.get("room_number", "")),
                    str(b.get("room_name", "")),
                ]
            ).lower()
        ]
    return jsonify({"bookings": bookings, "total": len(bookings)})


@app.route("/api/bookings/<booking_id>", methods=["GET"])
@login_required_api
def api_get_booking(booking_id: str):
    user = current_user()
    booking = repo.get_booking(booking_id)
    if not booking:
        return jsonify({"error": "Booking not found."}), 404
    if user["role"] == "guest" and booking.get("user_id") != user["user_id"]:
        return jsonify({"error": "Forbidden."}), 403
    return jsonify({"booking": booking})


@app.route("/api/bookings", methods=["POST"])
@login_required_api
def api_create_booking():
    user = current_user()
    payload = request.get_json(silent=True) or {}

    room_id = str(payload.get("room_id") or "").strip()
    if not room_id:
        return jsonify({"error": "Please select a room."}), 400
    room = repo.get_room(room_id)
    if not room:
        return jsonify({"error": "Selected room not found."}), 404
    if room.get("status") == "maintenance":
        return jsonify({"error": f"Room {room['room_number']} is currently under maintenance and unavailable."}), 409

    try:
        ci, co, nights = validate_booking_dates(payload.get("check_in"), payload.get("check_out"))
    except ValidationError as exc:
        return jsonify({"error": str(exc)}), 400

    try:
        guests_count = int(payload.get("guests_count", 1))
    except (TypeError, ValueError):
        return jsonify({"error": "Guests count must be a valid number."}), 400

    if guests_count < 1 or guests_count > int(room.get("capacity", 1)):
        return jsonify({"error": f"Room {room['room_number']} accommodates 1 to {room['capacity']} guests."}), 400

    # Staff/Admin can create walk-in bookings on behalf of a guest name/email
    if user["role"] in ("staff", "admin") and payload.get("guest_name"):
        guest_name = str(payload.get("guest_name")).strip()
        guest_email = sanitize_email(payload.get("guest_email") or user["email"])
        if not validate_email(guest_email):
            return jsonify({"error": "Please provide a valid guest email address."}), 400
        guest_phone = str(payload.get("guest_phone") or "").strip()
        owner_user_id = user["user_id"]
    else:
        guest_name = user["full_name"]
        guest_email = user["email"]
        guest_phone = str(payload.get("guest_phone") or user.get("phone") or "").strip()
        owner_user_id = user["user_id"]

    special_requests = str(payload.get("special_requests") or "").strip()[:500]
    pricing = compute_pricing(room["price_per_night"], nights)
    now = utc_now_iso()
    code_suffix = "".join(str(secrets.randbelow(10)) for _ in range(4))
    booking_id = f"BK-{ci.strftime('%Y%m%d')}-{uuid.uuid4().hex[:6].upper()}"
    confirmation_code = f"BA-{code_suffix}"

    booking = {
        "booking_id": booking_id,
        "confirmation_code": confirmation_code,
        "user_id": owner_user_id,
        "guest_name": guest_name,
        "guest_email": guest_email,
        "guest_phone": guest_phone,
        "room_id": room["room_id"],
        "room_number": room["room_number"],
        "room_name": room["name"],
        "room_category": room["category"],
        "room_image": room["image_url"],
        "check_in": ci.isoformat(),
        "check_out": co.isoformat(),
        "nights": nights,
        "guests_count": guests_count,
        "price_per_night": pricing["price_per_night"],
        "service_fee": pricing["service_fee"],
        "subtotal": pricing["subtotal"],
        "taxes": pricing["taxes"],
        "total_price": pricing["total_price"],
        "special_requests": special_requests,
        "status": "confirmed",
        "created_at": now,
        "updated_at": now,
        "checked_in_at": None,
        "checked_out_at": None,
        "cancelled_at": None,
    }

    try:
        saved = repo.create_booking_atomic(booking)
    except ConflictError as exc:
        return jsonify({"error": str(exc)}), 409
    except (ClientError, BotoCoreError) as exc:
        logger.error("DynamoDB booking error: %s", exc)
        return jsonify({"error": "Database error while creating reservation."}), 503

    # If arriving today and room is currently available, reflect live status as reserved
    if ci == today_date() and room.get("status") == "available":
        try:
            repo.update_room_status(room["room_id"], "reserved")
        except Exception:
            pass

    notif = notifier.dispatch(
        event_type="BOOKING_CREATED",
        subject=f"Booking Confirmed — {confirmation_code} (Room {room['room_number']})",
        message=(
            f"Dear {guest_name}, your reservation at Blissful Abodes is confirmed.\n"
            f"Confirmation Code: {confirmation_code}\n"
            f"Suite: {room['name']} (Room {room['room_number']})\n"
            f"Dates: {ci.isoformat()} to {co.isoformat()} ({nights} night{'s' if nights != 1 else ''})\n"
            f"Guests: {guests_count} | Total: ${pricing['total_price']:,.2f}"
        ),
        recipient_email=guest_email,
        recipient_role="guest",
        related_id=booking_id,
    )
    return jsonify(
        {
            "message": f"Reservation confirmed! Code: {confirmation_code}.",
            "booking": saved,
            "notification": notif,
        }
    ), 201


@app.route("/api/bookings/<booking_id>", methods=["PUT"])
@login_required_api
def api_modify_booking(booking_id: str):
    user = current_user()
    existing = repo.get_booking(booking_id)
    if not existing:
        return jsonify({"error": "Booking not found."}), 404
    if user["role"] == "guest" and existing.get("user_id") != user["user_id"]:
        return jsonify({"error": "Forbidden."}), 403
    if existing.get("status") in ("cancelled", "checked_out"):
        return jsonify({"error": f"Cannot modify a {existing['status']} reservation."}), 409

    payload = request.get_json(silent=True) or {}
    room = repo.get_room(existing["room_id"])
    if not room:
        return jsonify({"error": "Associated room not found."}), 404

    new_ci_str = payload.get("check_in", existing["check_in"])
    new_co_str = payload.get("check_out", existing["check_out"])
    allow_past = existing.get("status") == "checked_in"
    try:
        ci, co, nights = validate_booking_dates(new_ci_str, new_co_str, allow_past_start=allow_past)
    except ValidationError as exc:
        return jsonify({"error": str(exc)}), 400

    try:
        guests_count = int(payload.get("guests_count", existing["guests_count"]))
    except (TypeError, ValueError):
        return jsonify({"error": "Guests count must be a valid number."}), 400
    if guests_count < 1 or guests_count > int(room.get("capacity", 1)):
        return jsonify({"error": f"Room {room['room_number']} accommodates 1 to {room['capacity']} guests."}), 400

    pricing = compute_pricing(room["price_per_night"], nights)
    updated = dict(existing)
    updated["check_in"] = ci.isoformat()
    updated["check_out"] = co.isoformat()
    updated["nights"] = nights
    updated["guests_count"] = guests_count
    updated["service_fee"] = pricing["service_fee"]
    updated["subtotal"] = pricing["subtotal"]
    updated["taxes"] = pricing["taxes"]
    updated["total_price"] = pricing["total_price"]
    if "special_requests" in payload:
        updated["special_requests"] = str(payload.get("special_requests") or "").strip()[:500]
    updated["updated_at"] = utc_now_iso()

    try:
        saved = repo.update_booking_atomic(existing, updated, check_conflicts=True)
    except ConflictError as exc:
        return jsonify({"error": str(exc)}), 409

    notif = notifier.dispatch(
        event_type="BOOKING_MODIFIED",
        subject=f"Reservation Updated — {updated['confirmation_code']} (Room {updated['room_number']})",
        message=(
            f"Reservation {updated['confirmation_code']} for {updated['guest_name']} was updated to "
            f"{ci.isoformat()} – {co.isoformat()} ({nights} nights, {guests_count} guests). "
            f"Revised Total: ${pricing['total_price']:,.2f}."
        ),
        recipient_email=updated["guest_email"],
        recipient_role="guest",
        related_id=booking_id,
    )
    return jsonify({"message": "Reservation updated.", "booking": saved, "notification": notif})


@app.route("/api/bookings/<booking_id>/cancel", methods=["POST"])
@login_required_api
def api_cancel_booking(booking_id: str):
    user = current_user()
    existing = repo.get_booking(booking_id)
    if not existing:
        return jsonify({"error": "Booking not found."}), 404
    if user["role"] == "guest" and existing.get("user_id") != user["user_id"]:
        return jsonify({"error": "Forbidden."}), 403
    if existing.get("status") == "cancelled":
        return jsonify({"error": "Reservation is already cancelled."}), 409
    if existing.get("status") == "checked_out":
        return jsonify({"error": "Completed stays cannot be cancelled."}), 409
    if existing.get("status") == "checked_in" and user["role"] == "guest":
        return jsonify({"error": "Guests who have already checked in must contact the front desk."}), 409

    updated = dict(existing)
    updated["status"] = "cancelled"
    updated["cancelled_at"] = utc_now_iso()
    updated["updated_at"] = utc_now_iso()

    saved = repo.update_booking_atomic(existing, updated, check_conflicts=False)

    # Free room status if it was held for this booking
    room = repo.get_room(existing["room_id"])
    if room and room.get("status") == "reserved" and existing.get("check_in") == today_date().isoformat():
        try:
            repo.update_room_status(room["room_id"], "available")
        except Exception:
            pass

    notif = notifier.dispatch(
        event_type="BOOKING_CANCELLED",
        subject=f"Reservation Cancelled — {existing['confirmation_code']}",
        message=(
            f"Reservation {existing['confirmation_code']} for {existing['guest_name']} "
            f"(Room {existing['room_number']}, {existing['check_in']} to {existing['check_out']}) "
            f"has been cancelled. Dates have been released back to live inventory."
        ),
        recipient_email=existing["guest_email"],
        recipient_role="guest",
        related_id=booking_id,
    )
    return jsonify({"message": f"Booking {existing['confirmation_code']} cancelled.", "booking": saved, "notification": notif})


@app.route("/api/bookings/<booking_id>/check-in", methods=["POST"])
@role_required_api("staff", "admin")
def api_check_in(booking_id: str):
    existing = repo.get_booking(booking_id)
    if not existing:
        return jsonify({"error": "Booking not found."}), 404
    if existing.get("status") != "confirmed":
        return jsonify({"error": f"Only confirmed reservations can be checked in (current: {existing['status']})."}), 409

    now = utc_now_iso()
    updated = dict(existing)
    updated["status"] = "checked_in"
    updated["checked_in_at"] = now
    updated["updated_at"] = now
    saved = repo.update_booking_atomic(existing, updated, check_conflicts=False)

    try:
        repo.update_room_status(existing["room_id"], "occupied")
    except Exception as exc:
        logger.warning("Could not set room occupied during check-in: %s", exc)

    notif = notifier.dispatch(
        event_type="GUEST_CHECKED_IN",
        subject=f"Welcome Check-In — Room {existing['room_number']} ({existing['guest_name']})",
        message=(
            f"{existing['guest_name']} ({existing['confirmation_code']}) checked into "
            f"{existing['room_name']} (Room {existing['room_number']}). Occupancy updated to OCCUPIED."
        ),
        recipient_email=existing["guest_email"],
        recipient_role="staff",
        related_id=booking_id,
    )
    return jsonify({"message": f"{existing['guest_name']} checked into Room {existing['room_number']}.", "booking": saved, "notification": notif})


@app.route("/api/bookings/<booking_id>/check-out", methods=["POST"])
@role_required_api("staff", "admin")
def api_check_out(booking_id: str):
    existing = repo.get_booking(booking_id)
    if not existing:
        return jsonify({"error": "Booking not found."}), 404
    if existing.get("status") != "checked_in":
        return jsonify({"error": f"Only checked-in stays can be checked out (current: {existing['status']})."}), 409

    now = utc_now_iso()
    updated = dict(existing)
    updated["status"] = "checked_out"
    updated["checked_out_at"] = now
    updated["updated_at"] = now
    saved = repo.update_booking_atomic(existing, updated, check_conflicts=False)

    # Mark room for housekeeping turnover after checkout
    try:
        repo.update_room_status(existing["room_id"], "cleaning")
    except Exception as exc:
        logger.warning("Could not set room cleaning during check-out: %s", exc)

    notif = notifier.dispatch(
        event_type="GUEST_CHECKED_OUT",
        subject=f"Check-Out & Housekeeping Alert — Room {existing['room_number']}",
        message=(
            f"{existing['guest_name']} ({existing['confirmation_code']}) checked out of Room {existing['room_number']}. "
            f"Final bill: ${float(existing['total_price']):,.2f}. Room queued for CLEANING."
        ),
        recipient_email=existing["guest_email"],
        recipient_role="staff",
        related_id=booking_id,
    )
    return jsonify({"message": f"{existing['guest_name']} checked out. Room {existing['room_number']} sent to housekeeping.", "booking": saved, "notification": notif})


# ---------------------------------------------------------------------------
# Staff Front Desk Dashboard API
# ---------------------------------------------------------------------------


@app.route("/api/staff/dashboard", methods=["GET"])
@role_required_api("staff", "admin")
def api_staff_dashboard():
    rooms = repo.list_rooms()
    bookings = repo.list_bookings()
    summary = compute_occupancy_summary(rooms, bookings)
    today_iso = today_date().isoformat()

    arrivals = [b for b in bookings if b.get("status") == "confirmed" and b.get("check_in") >= today_iso]
    arrivals.sort(key=lambda b: b["check_in"])
    in_house = [b for b in bookings if b.get("status") == "checked_in"]
    departures = [b for b in bookings if b.get("status") == "checked_in" and b.get("check_out") <= (today_date() + dt.timedelta(days=2)).isoformat()]
    departures.sort(key=lambda b: b["check_out"])

    # Map current occupant or next booking to each room for live occupancy cards
    room_meta = []
    for r in rooms:
        item = dict(r)
        active_guest = next(
            (b for b in bookings if b.get("room_id") == r["room_id"] and b.get("status") == "checked_in"),
            None,
        )
        next_booking = sorted(
            [
                b
                for b in bookings
                if b.get("room_id") == r["room_id"] and b.get("status") == "confirmed" and b.get("check_out") >= today_iso
            ],
            key=lambda b: b["check_in"],
        )
        item["active_booking"] = active_guest
        item["next_booking"] = next_booking[0] if next_booking else None
        room_meta.append(item)

    notifications = repo.list_notifications()[:15]
    return jsonify(
        {
            "summary": summary,
            "rooms": room_meta,
            "arrivals": arrivals[:15],
            "in_house": in_house,
            "departures": departures,
            "notifications": notifications,
        }
    )


# ---------------------------------------------------------------------------
# Admin Role Management (RBAC), Analytics & Notifications APIs
# ---------------------------------------------------------------------------


@app.route("/api/users", methods=["GET"])
@role_required_api("admin")
def api_list_users():
    users = [public_user(u) for u in repo.list_users()]
    return jsonify({"users": users, "total": len(users)})


@app.route("/api/users/<user_id>/role", methods=["PATCH"])
@role_required_api("admin")
def api_update_user_role(user_id: str):
    payload = request.get_json(silent=True) or {}
    new_role = str(payload.get("role") or "").strip().lower()
    if new_role not in USER_ROLES:
        return jsonify({"error": f"Role must be one of: {', '.join(USER_ROLES)}."}), 400

    target = repo.get_user(user_id)
    if not target:
        return jsonify({"error": "User not found."}), 404

    actor = current_user()
    if target["user_id"] == actor["user_id"] and new_role != "admin":
        return jsonify({"error": "You cannot remove your own Administrator privileges."}), 400

    old_role = target.get("role", "guest")
    target["role"] = new_role
    target["updated_at"] = utc_now_iso()
    repo.put_user(target)

    notif = notifier.dispatch(
        event_type="ROLE_UPDATED",
        subject=f"RBAC Role Changed — {target['full_name']} ({new_role.upper()})",
        message=(
            f"Admin {actor['full_name']} updated {target['full_name']} ({target['email']}) "
            f"from {old_role.upper()} to {new_role.upper()} in {USERS_TABLE}."
        ),
        recipient_email=target["email"],
        recipient_role="admin",
        related_id=user_id,
    )
    return jsonify({"message": f"Updated {target['full_name']}'s role to {new_role}.", "user": public_user(target), "notification": notif})


@app.route("/api/users/<user_id>/status", methods=["PATCH"])
@role_required_api("admin")
def api_update_user_status(user_id: str):
    payload = request.get_json(silent=True) or {}
    if "is_active" not in payload:
        return jsonify({"error": "is_active boolean is required."}), 400
    is_active = bool(payload["is_active"])

    target = repo.get_user(user_id)
    if not target:
        return jsonify({"error": "User not found."}), 404
    actor = current_user()
    if target["user_id"] == actor["user_id"] and not is_active:
        return jsonify({"error": "You cannot suspend your own administrator account."}), 400

    target["is_active"] = is_active
    target["updated_at"] = utc_now_iso()
    repo.put_user(target)

    state_label = "ACTIVATED" if is_active else "SUSPENDED"
    notifier.dispatch(
        event_type="ACCOUNT_STATUS_CHANGED",
        subject=f"Account {state_label} — {target['email']}",
        message=f"Admin {actor['full_name']} set {target['full_name']} ({target['email']}) account status to {state_label}.",
        recipient_email=target["email"],
        recipient_role="admin",
        related_id=user_id,
    )
    return jsonify({"message": f"Account {state_label.lower()}.", "user": public_user(target)})


@app.route("/api/notifications", methods=["GET"])
@login_required_api
def api_list_notifications():
    user = current_user()
    all_notifs = repo.list_notifications()
    if user["role"] == "guest":
        filtered = [n for n in all_notifs if sanitize_email(n.get("recipient_email")) == sanitize_email(user["email"])]
    else:
        filtered = all_notifs
    limit = min(100, max(1, int(request.args.get("limit", "50") or 50)))
    return jsonify(
        {
            "notifications": filtered[:limit],
            "total": len(filtered),
            "sns_mode": "aws_sns" if notifier.use_aws_sns else "local_simulation",
            "topic_arn": SNS_TOPIC_ARN or "local:sns:blissful-abodes-notifications",
        }
    )


@app.route("/api/notifications/broadcast", methods=["POST"])
@role_required_api("admin")
def api_broadcast_notification():
    payload = request.get_json(silent=True) or {}
    subject = str(payload.get("subject") or "").strip()
    message = str(payload.get("message") or "").strip()
    audience = str(payload.get("recipient_role") or "staff").strip().lower()
    if not subject or not message:
        return jsonify({"error": "Subject and message are required."}), 400
    if audience not in ("guest", "staff", "admin", "all"):
        audience = "staff"

    actor = current_user()
    notif = notifier.dispatch(
        event_type="ADMIN_BROADCAST",
        subject=subject,
        message=f"{message}\n\n— Sent by {actor['full_name']} (Admin)",
        recipient_email=f"{audience}@blissfulabodes.com",
        recipient_role=audience,
        related_id=actor["user_id"],
    )
    return jsonify({"message": "Notification dispatched via SNS pipeline.", "notification": notif}), 201


@app.route("/api/admin/analytics", methods=["GET"])
@role_required_api("admin")
def api_admin_analytics():
    rooms = repo.list_rooms()
    bookings = repo.list_bookings()
    users = repo.list_users()
    notifications = repo.list_notifications()
    summary = compute_occupancy_summary(rooms, bookings)

    # Breakdown by room category
    category_stats: Dict[str, Dict[str, Any]] = {}
    for cat in ROOM_CATEGORIES:
        cat_rooms = [r for r in rooms if r.get("category") == cat]
        cat_bookings = [
            b
            for b in bookings
            if b.get("room_category") == cat and b.get("status") in ("confirmed", "checked_in", "checked_out")
        ]
        category_stats[cat] = {
            "rooms": len(cat_rooms),
            "bookings": len(cat_bookings),
            "revenue": round(sum(float(b.get("total_price", 0)) for b in cat_bookings), 2),
        }

    # Floor occupancy
    floors: Dict[str, Dict[str, int]] = {}
    for r in rooms:
        fk = f"Floor {r.get('floor', 1)}"
        floors.setdefault(fk, {"total": 0, "occupied": 0, "available": 0})
        floors[fk]["total"] += 1
        if r.get("status") in ("occupied", "reserved"):
            floors[fk]["occupied"] += 1
        elif r.get("status") == "available":
            floors[fk]["available"] += 1

    # Booking status counts
    booking_counts = {s: 0 for s in BOOKING_STATUSES}
    for b in bookings:
        st = b.get("status", "confirmed")
        booking_counts[st] = booking_counts.get(st, 0) + 1

    # Role counts
    role_counts = {r: 0 for r in USER_ROLES}
    for u in users:
        role = u.get("role", "guest")
        role_counts[role] = role_counts.get(role, 0) + 1

    non_cancelled = [b for b in bookings if b.get("status") != "cancelled"]
    avg_stay = round(sum(int(b.get("nights", 1)) for b in non_cancelled) / len(non_cancelled), 1) if non_cancelled else 0
    avg_booking_value = (
        round(sum(float(b.get("total_price", 0)) for b in non_cancelled) / len(non_cancelled), 2)
        if non_cancelled
        else 0
    )

    return jsonify(
        {
            "summary": summary,
            "avg_stay_nights": avg_stay,
            "avg_booking_value": avg_booking_value,
            "total_bookings": len(bookings),
            "total_users": len(users),
            "total_notifications": len(notifications),
            "booking_counts": booking_counts,
            "role_counts": role_counts,
            "category_stats": category_stats,
            "floor_stats": floors,
            "cloud": {
                "mode": repo.mode,
                "mode_reason": MODE_REASON,
                "aws_region": AWS_REGION,
                "rooms_table": ROOMS_TABLE,
                "bookings_table": BOOKINGS_TABLE,
                "users_table": USERS_TABLE,
                "notifications_table": NOTIFICATIONS_TABLE,
                "sns_mode": "aws_sns" if notifier.use_aws_sns else "local_simulation",
                "sns_topic_arn": SNS_TOPIC_ARN or "Not configured (using local simulation)",
                "auth_method": "IAM Instance Profile / Boto3 Default Chain",
            },
        }
    )


if __name__ == "__main__":
    port = int(os.environ.get("PORT", "5000"))
    debug = os.environ.get("FLASK_DEBUG", "0") == "1"
    logger.info(
        "Starting Blissful Abodes Hotel Booking on http://127.0.0.1:%s | mode=%s | sns=%s",
        port,
        repo.mode,
        "aws_sns" if notifier.use_aws_sns else "local_simulation",
    )
    app.run(host="127.0.0.1", port=port, debug=debug)
