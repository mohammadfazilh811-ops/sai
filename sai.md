# Blissful Abodes Hotel Booking

A cloud-native, full-stack hotel reservation and live occupancy management application built with **Python Flask**, **Boto3**, **Amazon DynamoDB**, **Amazon SNS**, **AWS IAM Roles / Instance Profiles**, and **Amazon EC2**.

---

## 1. Project Overview

**Blissful Abodes Hotel Booking** delivers a luxury boutique hospitality storefront paired with real-time front-desk operations and centralized role-based administration.

The application runs seamlessly in **two clearly separated modes**:

- **AWS Production Mode (`APP_MODE=aws` or auto-detected via IAM Instance Profile):** Persists rooms, bookings, atomic night-lock records, users/RBAC roles, and notifications inside **Amazon DynamoDB**, and publishes real-time operational emails/SMS/alerts to **Amazon SNS**.
- **Local Demo Mode (`APP_MODE=local` or automatic fallback when AWS credentials are unavailable):** Persists all records across restarts inside `instance/demo_data.json` using thread-safe atomic writes, seeds realistic sample hotel rooms/bookings/users, and simulates Amazon SNS notifications with full audit logging.

---

## 2. Problem Statement

Traditional hotel reservation processes often suffer from uncoordinated room availability tracking, delayed booking confirmations, and insecure role administration. Staff members frequently struggle to maintain live occupancy data, leading to potential overbooking and administrative friction. Blissful Abodes solves these challenges using Flask and AWS to automate notifications via SNS, prevent double-bookings with DynamoDB atomic night locks, and centralize role-based management in DynamoDB.

---

## 3. Key Features

### Guest Experience
- Editorial homepage with live check-in / check-out search bar and real-time room availability summary.
- Full suites & villas catalog with live date-range conflict checking, category pills (`Standard`, `Deluxe`, `Suite`, `Villa`, `Penthouse`), guest capacity filter, max nightly price, keyword search, sorting, and available-only filter.
- Room detail pages featuring upcoming reserved dates, amenities, live nightly price breakdown (room charge + resort service fee + 12% hospitality tax), and instant reservation booking.
- **My Stays** dashboard to inspect bookings, modify stay dates/guests/requests, cancel reservations (releasing dates immediately), print itemized confirmation receipts, and review personal SNS notifications.

### Staff / Front Desk Hub
- Live Occupancy KPIs (available suites, occupancy rate, today's arrivals, in-house guests).
- Interactive **Room Occupancy Matrix** across all floors with one-click status updates (`Available`, `Occupied`, `Reserved`, `Cleaning`, `Maintenance`).
- Guest **Check-In** (marks booking `checked_in`, room `occupied`, sends SNS alert) and **Check-Out** (marks booking `checked_out`, queues room as `cleaning`, sends SNS alert).
- **Walk-In Booking** creation for front desk guests.
- Real-time SNS operational alert feed.

### Admin & Centralized RBAC Console
- Revenue by suite collection and floor occupancy analytics charts.
- Full **Room Inventory CRUD** (create, edit, feature, delete rooms with validation preventing deletion of rooms with active bookings).
- Centralized **Role-Based Access Control (RBAC)** user management (`guest`, `staff`, `admin`) plus account activation/suspension, with SNS security audit alerts on every role change.
- Complete reservation audit ledger.
- **SNS Notification Center** with manual broadcast / test alert composer.
- Non-secret **AWS Diagnostics** panel displaying active backend mode, region, DynamoDB table names, SNS topic ARN, and authentication method.

### Anti-Overbooking Engine
- Overlapping range check: `existing.check_in < requested.check_out AND existing.check_out > requested.check_in`.
- **In AWS DynamoDB Mode:** Reservations run inside `transact_write_items` with night-level lock items (`LOCK#<room_id>#<YYYY-MM-DD>`) guarded by `ConditionExpression: attribute_not_exists(booking_id)`. Concurrent requests for the same room & night fail atomically with HTTP `409 Conflict`.
- **In Local Demo Mode:** A `threading.RLock()` guards conflict validation and atomic temp-file replacement (`os.replace`) into `instance/demo_data.json`.

---

## 4. Technology Stack

| Layer | Technology |
| --- | --- |
| Backend | Python 3.10+, Flask 3.1, Werkzeug (PBKDF2 password hashing), Gunicorn |
| AWS SDK | Boto3 / Botocore (default credential provider chain) |
| Frontend | HTML5, CSS3 (responsive luxury design system), Vanilla JavaScript |
| Database | Amazon DynamoDB (4 tables) / Local JSON (`instance/demo_data.json`) |
| Notifications | Amazon SNS (`sns:Publish`) / Local simulation log |
| Access Management | AWS IAM Roles & EC2 Instance Profiles (least privilege) |
| Cloud Hosting | Amazon EC2 (Amazon Linux 2023 + systemd) |

---

## 5. Project Folder Structure

```text
blissful-abodes/
├── app.py                     # Complete single-file Flask backend + Boto3 DynamoDB/SNS integration
├── requirements.txt           # Python dependencies
├── .env.example               # Non-secret environment variable template
├── .gitignore                 # Git ignore rules
├── iam_policy.json            # Least-privilege IAM policy for EC2 instance profile
├── deploy_ec2.sh              # Automated Amazon Linux 2023 EC2 deployment script
├── README.md                  # Full documentation & AWS deployment guide
├── templates/
│   ├── base.html              # Shared responsive layout, role-aware nav & footer
│   ├── index.html             # Sanctuary homepage & live search dock
│   ├── rooms.html             # Live availability room catalog & filters
│   ├── room_detail.html       # Suite showcase, reserved dates & booking form
│   ├── bookings.html          # Guest My Stays, modify/cancel, receipt & SNS log
│   ├── staff.html             # Front desk occupancy matrix, check-in/out & walk-ins
│   ├── admin.html             # Analytics, Room CRUD, RBAC, SNS & AWS diagnostics
│   ├── login.html             # Sign In / Guest Registration with demo autofill
│   └── error.html             # Clean 403 / 404 / 500 error page
├── static/
│   ├── css/
│   │   └── style.css          # Editorial hospitality CSS design system
│   ├── js/
│   │   └── script.js          # Shared API helper, modals, pricing & toast utilities
│   └── images/                # Local hotel suite & hero photography
└── instance/
    └── demo_data.json         # Persistent local demo dataset (auto-seeded on first run)
```

---

## 6. Application Architecture

```text
Guest / Staff / Admin Browser (HTML5 + CSS3 + JS)
                     │
                     ▼  HTTP / JSON REST API
        Amazon EC2 (Gunicorn + Flask app.py)
        [Attached IAM Instance Profile — NO static keys]
           ├──► Amazon DynamoDB (BlissfulRooms, BlissfulBookings + LOCK#, BlissfulUsers, BlissfulNotifications)
           └──► Amazon SNS Topic (blissful-abodes-notifications) ──► Email / SMS / Ops Alerts
```

---

## 7. DynamoDB Table Design

All table names are configurable through environment variables:

| Env Var | Default Table Name | Partition Key | Key Attributes |
| --- | --- | --- | --- |
| `ROOMS_TABLE` | `BlissfulRooms` | `room_id` (String) | `room_number`, `name`, `category`, `floor`, `price_per_night`, `capacity`, `bed_type`, `size_sqft`, `status`, `amenities`, `description`, `image_url`, `is_featured`, `updated_at` |
| `BOOKINGS_TABLE` | `BlissfulBookings` | `booking_id` (String) | `confirmation_code`, `user_id`, `guest_name`, `guest_email`, `room_id`, `room_number`, `room_name`, `room_category`, `check_in`, `check_out`, `nights`, `guests_count`, `subtotal`, `taxes`, `total_price`, `special_requests`, `status`, `created_at` (plus atomic lock items `LOCK#<room_id>#<YYYY-MM-DD>`) |
| `USERS_TABLE` | `BlissfulUsers` | `user_id` (String) | `email`, `full_name`, `phone`, `role` (`guest`/`staff`/`admin`), `password_hash`, `is_active`, `created_at`, `updated_at` |
| `NOTIFICATIONS_TABLE` | `BlissfulNotifications` | `notification_id` (String) | `event_type`, `subject`, `message`, `recipient_email`, `recipient_role`, `related_id`, `topic_arn`, `message_id`, `delivery_mode`, `status`, `created_at` |

### Create the 4 Tables via AWS CLI

```bash
REGION="us-east-1"

aws dynamodb create-table --region "$REGION" \
  --table-name BlissfulRooms \
  --attribute-definitions AttributeName=room_id,AttributeType=S \
  --key-schema AttributeName=room_id,KeyType=HASH \
  --billing-mode PAY_PER_REQUEST

aws dynamodb create-table --region "$REGION" \
  --table-name BlissfulBookings \
  --attribute-definitions AttributeName=booking_id,AttributeType=S \
  --key-schema AttributeName=booking_id,KeyType=HASH \
  --billing-mode PAY_PER_REQUEST

aws dynamodb create-table --region "$REGION" \
  --table-name BlissfulUsers \
  --attribute-definitions AttributeName=user_id,AttributeType=S \
  --key-schema AttributeName=user_id,KeyType=HASH \
  --billing-mode PAY_PER_REQUEST

aws dynamodb create-table --region "$REGION" \
  --table-name BlissfulNotifications \
  --attribute-definitions AttributeName=notification_id,AttributeType=S \
  --key-schema AttributeName=notification_id,KeyType=HASH \
  --billing-mode PAY_PER_REQUEST
```

*(When the app connects to empty DynamoDB tables for the first time, `app.py` automatically seeds realistic rooms, demo accounts, sample bookings, and notification logs.)*

---

## 8. IAM Role & Permission Requirements

1. Open **AWS IAM → Policies → Create policy** and paste [`iam_policy.json`](iam_policy.json), replacing `ACCOUNT_ID` and region if needed.
2. Create an **IAM Role** with trusted entity **AWS service → EC2**.
3. Attach your least-privilege policy (`BlissfulAbodesLeastPrivilegePolicy`).
4. Attach this role as the **IAM Instance Profile** of your EC2 instance.
5. **Security rule:** Never configure `AWS_ACCESS_KEY_ID` or `AWS_SECRET_ACCESS_KEY` inside the code, `.env`, or frontend. Boto3 authenticates automatically through the EC2 instance metadata service (IMDSv2).

---

## 9. Amazon SNS Topic Configuration

```bash
REGION="us-east-1"

# 1. Create the SNS topic
aws sns create-topic --region "$REGION" --name blissful-abodes-notifications

# 2. Subscribe an email address for live booking & operations alerts
aws sns subscribe --region "$REGION" \
  --topic-arn "arn:aws:sns:${REGION}:ACCOUNT_ID:blissful-abodes-notifications" \
  --protocol email \
  --notification-endpoint "operations@yourdomain.com"
```

Confirm the subscription link sent to your inbox, then set `SNS_TOPIC_ARN` in `.env` on EC2.

### Events Published to SNS
- `USER_REGISTERED`
- `BOOKING_CREATED`
- `BOOKING_MODIFIED`
- `BOOKING_CANCELLED`
- `GUEST_CHECKED_IN`
- `GUEST_CHECKED_OUT`
- `ROOM_CREATED`
- `ROOM_STATUS_CHANGED`
- `ROLE_UPDATED`
- `ACCOUNT_STATUS_CHANGED`
- `ADMIN_BROADCAST`

---

## 10. Local Installation & Execution

```powershell
# 1. Create virtual environment
python -m venv .venv

# 2. Activate (Windows PowerShell)
.\.venv\Scripts\Activate.ps1

# 3. Install dependencies
pip install -r requirements.txt

# 4. Run locally (auto-detects AWS; falls back cleanly to Local Demo Mode)
python app.py
```

Open **http://127.0.0.1:5000** in your browser.

### Pre-Seeded Demo Accounts

| Role | Email | Password | Access Scope |
| --- | --- | --- | --- |
| Guest | `guest@blissfulabodes.com` | `Guest@123` | Browse suites, create/modify/cancel own stays, view own SNS alerts |
| Staff (Front Desk) | `staff@blissfulabodes.com` | `Staff@123` | Live occupancy matrix, room status updates, check-in/out, walk-ins |
| Admin | `admin@blissfulabodes.com` | `Admin@123` | Analytics, room CRUD, RBAC user roles, all bookings, SNS broadcast, AWS diagnostics |

---

## 11. Environment Variable Configuration

Only **non-secret** settings belong in `.env` (see `.env.example`):

| Variable | Description | Default |
| --- | --- | --- |
| `APP_MODE` | `auto`, `aws`, or `local` | `auto` |
| `AWS_REGION` | AWS region for DynamoDB & SNS | `us-east-1` |
| `ROOMS_TABLE` | DynamoDB rooms table name | `BlissfulRooms` |
| `BOOKINGS_TABLE` | DynamoDB bookings + lock table name | `BlissfulBookings` |
| `USERS_TABLE` | DynamoDB users & RBAC table name | `BlissfulUsers` |
| `NOTIFICATIONS_TABLE` | DynamoDB notification audit table name | `BlissfulNotifications` |
| `SNS_TOPIC_ARN` | Target Amazon SNS topic ARN | *(empty → local sim)* |
| `SECRET_KEY` | Flask session signing key | *(auto-generated locally)* |
| `PORT` | HTTP listen port | `5000` |
| `SESSION_COOKIE_SECURE` | Set `1` behind HTTPS/ALB | `0` |

---

## 12. AWS EC2 Deployment Steps

1. Launch an **Amazon Linux 2023** EC2 instance (`t3.micro` or `t3.small`).
2. Attach the **IAM Instance Profile** created in Section 8.
3. Configure Security Group inbound rules: SSH (`22`) from your IP, and TCP `5000` (or `80`/`443` behind Nginx/ALB).
4. Create the 4 DynamoDB tables (Section 7) and SNS topic (Section 9).
5. Copy the project files to the EC2 instance and run:
   ```bash
   chmod +x deploy_ec2.sh
   SNS_TOPIC_ARN="arn:aws:sns:us-east-1:ACCOUNT_ID:blissful-abodes-notifications" ./deploy_ec2.sh
   ```
6. Verify service health:
   ```bash
   curl http://127.0.0.1:5000/api/health
   ```
   Confirm `"mode": "aws"` and `"sns_mode": "aws_sns"`.

---

## 13. Testing Instructions

Run through these end-to-end checks locally or on EC2:
- **Public browsing:** Homepage (`/`), `/rooms` date filtering, `/rooms/RM-201` detail & live price calculation.
- **Guest flow:** Sign in as Guest, reserve an available room, verify double-booking the same room & dates returns `409 Conflict`, modify dates, print receipt, cancel reservation, verify SNS notifications log.
- **Persistence:** Stop and restart `app.py`, confirm newly created/cancelled bookings persist in `instance/demo_data.json`.
- **Front Desk flow:** Sign in as Staff, change room housekeeping status, check in an upcoming arrival, check out an in-house guest (confirm room moves to `cleaning`), create a walk-in booking.
- **Admin flow:** Sign in as Admin, add/edit/delete a suite, change a user's RBAC role and confirm `ROLE_UPDATED` SNS alert, send an SNS broadcast, check `/admin` AWS Diagnostics tab.
- **Security checks:** Guest calling `/api/users` or `/api/admin/analytics` returns HTTP `403`. Unauthenticated `/api/bookings` returns HTTP `401`.
