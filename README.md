# Movie Vision-X (Movie Magic)

![Python](https://img.shields.io/badge/Python-3.12-3776AB?logo=python&logoColor=white)
![Flask](https://img.shields.io/badge/Flask-3.x-000000?logo=flask&logoColor=white)
![AWS EC2](https://img.shields.io/badge/AWS-EC2-FF9900?logo=amazonwebservices&logoColor=white)
![Amazon DynamoDB](https://img.shields.io/badge/AWS-DynamoDB-4053D6?logo=amazondynamodb&logoColor=white)
![Amazon SNS](https://img.shields.io/badge/AWS-SNS-FF4F8B?logo=amazonwebservices&logoColor=white)
![AWS IAM](https://img.shields.io/badge/AWS-IAM%20Least%20Privilege-DD344C?logo=amazonwebservices&logoColor=white)
[![Live Demo](https://img.shields.io/badge/Live%20Demo-Amazon%20EC2-10B981?logo=amazonwebservices&logoColor=white)](http://52.64.112.122)

> **Live Application URL:** http://52.64.112.122  
> **Health Check Endpoint:** http://52.64.112.122/health  
> *(Hosted on Amazon EC2 in `ap-southeast-2`; if the EC2 instance is stopped/restarted or terminated for lab cleanup, update this IP accordingly.)*

A cloud-native movie ticket booking web application built with **Python**, **Flask**, and **Boto3**, deployed on **Amazon EC2** behind **Gunicorn** and **Nginx**, backed by **Amazon DynamoDB** and **Amazon SNS**, and secured with an **EC2 IAM Instance Profile** (zero hardcoded AWS credentials).

---

## Problem Statement & Overview

Traditional movie ticket booking often suffers from long queues, unclear seat availability, and delayed or missing confirmations during busy releases. **Movie Vision-X (Movie Magic)** lets moviegoers register, log in, search showtimes by city or genre, pick exact seats on an interactive seat map, reserve tickets atomically without double-booking conflicts, and receive booking notifications via Amazon SNS.

---

## Cloud Architecture

```mermaid
flowchart LR
    User["User Browser<br/>HTTP :80 (Lab) / HTTPS :443"] -->|"Requests + CSRF Token"| Nginx["Nginx Reverse Proxy<br/>(Amazon EC2)"]
    Nginx -->|"Unix Socket"| Gunicorn["Gunicorn WSGI Server<br/>app.py + Boto3"]
    IAM["IAM Instance Profile<br/>MovieVisionX-EC2-Role"] -.->|"Temporary STS Credentials"| Gunicorn
    Gunicorn -->|"PutItem / Scan / Query /<br/>TransactWriteItems"| DDB["Amazon DynamoDB<br/>Users | Movies | Bookings (+GSI)"]
    Gunicorn -->|"Publish / Subscribe"| SNS["Amazon SNS Topic<br/>MovieVisionX-Booking-Notifications"]
    SNS -->|"Email Fan-Out"| Inbox["Confirmed Subscribers"]
```

### AWS Services Used

| Service | Resource Name (Default) | Role in Movie Vision-X |
| :--- | :--- | :--- |
| **Amazon EC2** | `MovieVisionX-Server` (`t3.micro` / `t2.micro`, Ubuntu 24.04 LTS) | Hosts the Flask application served by Gunicorn and Nginx. |
| **Amazon DynamoDB** | `MovieVisionX_Users`, `MovieVisionX_Movies`, `MovieVisionX_Bookings` | Stores users, showtimes/seat maps, and bookings using On-Demand capacity and atomic `TransactWriteItems`. |
| **Amazon SNS** | `MovieVisionX-Booking-Notifications` (Standard Topic) | Sends non-sensitive booking and cancellation email alerts to confirmed topic subscribers. |
| **AWS IAM** | `MovieVisionX-EC2-Role` + `MovieVisionX-LeastPrivilege-Policy` | Supplies temporary credentials to Boto3 via EC2 IMDSv2—no access keys stored on disk or in Git. |
| **Amazon CloudWatch** | Built-in EC2, DynamoDB & SNS metrics | Monitors CPU, network traffic, database errors/throttles, and SNS publish/delivery counts. |

---

## Key Features & Routes

| Feature | Route | Backend Behavior |
| :--- | :--- | :--- |
| **Browse & Search Movies** | `GET /` | Paginated DynamoDB `Scan` with title/theater search and city/genre filters. |
| **Register & Login** | `GET/POST /register`, `GET/POST /login`, `POST /logout` | Werkzeug PBKDF2 password hashing, conditional `PutItem` (`attribute_not_exists(email)`), CSRF validation, and session token rotation. |
| **Interactive Seat Map & Booking** | `GET /movies/<movie_id>`, `POST /movies/<movie_id>/book` | 40-seat grid (`A1`–`E8`, max 10 per booking) reserved atomically with `TransactWriteItems` to prevent race-condition double-booking, followed by SNS publish. |
| **Ticket Receipt & Ownership Guard** | `GET /bookings/<booking_id>` | Printable ticket receipt enforcing record ownership (`403 Forbidden` for unauthorized users). |
| **Dashboard & Cancellation** | `GET /dashboard`, `POST /bookings/<booking_id>/cancel` | Paginated GSI `Query` (`user_email-index`, newest first) and atomic cancellation releasing seats back to `MovieVisionX_Movies`. |
| **SNS Email Subscription** | `POST /notifications/subscribe` | Calls `sns.subscribe()` for the user's email (AWS sends a confirmation link valid for 48 hours). |
| **Admin Showtime Panel** | `GET /admin`, `POST /admin/movies/add`, `POST /admin/movies/<id>/delete` | Role-gated showtime creation and safe deletion (blocked if any seats are booked). |
| **Health Check** | `GET /health` | Returns JSON status (`{"status": "ok", "service": "MovieVisionX", ...}`) for Nginx/monitoring checks. |

---

## DynamoDB Data Model

| Table Name | Primary Key & Indexes | Key Attributes |
| :--- | :--- | :--- |
| `MovieVisionX_Users` | PK: `email` (`S`) | `user_id` (`S`), `full_name` (`S`), `city` (`S`), `password_hash` (`S`), `role` (`S`), `created_at` (`S`) |
| `MovieVisionX_Movies` | PK: `movie_id` (`S`) | `title` (`S`), `genre` (`S`), `city` (`S`), `theater` (`S`), `show_date` (`S`), `show_time` (`S`), `price` (`N`), `total_seats` (`N`), `available_seats` (`N`), `seat_map` (`M`) |
| `MovieVisionX_Bookings` | PK: `booking_id` (`S`)<br>GSI: `user_email-index` (PK: `user_email` `S`, SK: `created_at` `S`) | `user_email` (`S`), `movie_id` (`S`), `movie_title` (`S`), `seats` (`L`), `seat_count` (`N`), `total_amount` (`N`), `status` (`S`), `sns_status` (`S`), `sns_message_id` (`S`), `created_at` (`S`) |

---

## Repository Structure

```text
MOVIE-VISION-X/
├── templates/
│   ├── admin.html
│   ├── base.html
│   ├── booking_confirmation.html
│   ├── dashboard.html
│   ├── error.html
│   ├── index.html
│   ├── login.html
│   ├── movie_detail.html
│   └── register.html
├── app.py
├── requirements.txt
├── README.md
├── .gitignore
└── .env.example
```

---

## Environment Configuration

Copy `.env.example` to `.env` for local runs or `/etc/movievisionx.env` on EC2. **Flask and Gunicorn do NOT load `.env.example` automatically.**

```ini
FLASK_SECRET_KEY=<generate-a-long-random-hex-secret>
FLASK_DEBUG=false
SESSION_COOKIE_SECURE=false

AWS_REGION=us-east-1
DYNAMODB_USERS_TABLE=MovieVisionX_Users
DYNAMODB_MOVIES_TABLE=MovieVisionX_Movies
DYNAMODB_BOOKINGS_TABLE=MovieVisionX_Bookings
DYNAMODB_BOOKINGS_USER_INDEX=user_email-index
SNS_TOPIC_ARN=arn:aws:sns:us-east-1:<ACCOUNT_ID>:MovieVisionX-Booking-Notifications
```

> **Security Note:** Keep `SESSION_COOKIE_SECURE=false` only during HTTP-only lab testing on an EC2 IP. Set `SESSION_COOKIE_SECURE=true` once HTTPS/TLS is configured. Never commit `.env` or AWS credentials to Git.

---

## Least-Privilege IAM Policy (`MovieVisionX-LeastPrivilege-Policy`)

Attach this customer-managed policy to an EC2 IAM Role named `MovieVisionX-EC2-Role` (trusted service: `ec2.amazonaws.com`). Replace `<REGION>` and `<ACCOUNT_ID>`:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "DynamoDBUsersAndMoviesAccess",
      "Effect": "Allow",
      "Action": [
        "dynamodb:GetItem",
        "dynamodb:PutItem",
        "dynamodb:UpdateItem",
        "dynamodb:DeleteItem",
        "dynamodb:Scan"
      ],
      "Resource": [
        "arn:aws:dynamodb:<REGION>:<ACCOUNT_ID>:table/MovieVisionX_Users",
        "arn:aws:dynamodb:<REGION>:<ACCOUNT_ID>:table/MovieVisionX_Movies"
      ]
    },
    {
      "Sid": "DynamoDBBookingsAndGSIAccess",
      "Effect": "Allow",
      "Action": [
        "dynamodb:GetItem",
        "dynamodb:PutItem",
        "dynamodb:UpdateItem",
        "dynamodb:Query"
      ],
      "Resource": [
        "arn:aws:dynamodb:<REGION>:<ACCOUNT_ID>:table/MovieVisionX_Bookings",
        "arn:aws:dynamodb:<REGION>:<ACCOUNT_ID>:table/MovieVisionX_Bookings/index/user_email-index"
      ]
    },
    {
      "Sid": "SNSTopicPublishAndSubscribe",
      "Effect": "Allow",
      "Action": [
        "sns:Publish",
        "sns:Subscribe"
      ],
      "Resource": "arn:aws:sns:<REGION>:<ACCOUNT_ID>:MovieVisionX-Booking-Notifications"
    }
  ]
}
```

---

## EC2 Deployment Guide (Amazon Linux 2023)

> **Note:** GitHub hosts your source code repository. Flask/Boto3 backends require a compute server (such as Amazon EC2) rather than GitHub Pages.

### 1. Install Dependencies & Clone Repository

```bash
sudo dnf update -y
sudo dnf install -y git python3 python3-pip nginx
aws sts get-caller-identity   # Verify MovieVisionX-EC2-Role is attached

mkdir -p /home/ec2-user/MovieVisionX
cd /home/ec2-user/MovieVisionX
git clone https://github.com/Tripura-2007/MOVIE-VISION-X.git .

python3 -m venv .venv
source .venv/bin/activate
pip install --upgrade pip
pip install -r requirements.txt
```

### 2. Configure `/etc/movievisionx.env` & Seed Sample Data

```bash
python3 -c "import secrets; print(secrets.token_hex(32))"
sudo cp .env.example /etc/movievisionx.env
sudo chown root:ec2-user /etc/movievisionx.env
sudo chmod 640 /etc/movievisionx.env
sudo nano /etc/movievisionx.env
```

Load the environment variables and initialize sample movies + an admin account:

```bash
set -a && source /etc/movievisionx.env && set +a
flask --app app.py seed-movies
flask --app app.py create-admin
```

### 3. Configure `systemd` Service (`/etc/systemd/system/movievisionx.service`)

```ini
[Unit]
Description=Gunicorn service for Movie Vision-X
After=network.target

[Service]
User=ec2-user
Group=ec2-user
WorkingDirectory=/home/ec2-user/MovieVisionX
EnvironmentFile=/etc/movievisionx.env
Environment="PATH=/home/ec2-user/MovieVisionX/.venv/bin"
ExecStart=/home/ec2-user/MovieVisionX/.venv/bin/gunicorn --workers 3 --bind 127.0.0.1:8000 app:app
Restart=always
RestartSec=5

[Install]
WantedBy=multi-user.target
```

Enable and start Gunicorn:

```bash
sudo systemctl daemon-reload
sudo systemctl enable --now movievisionx
curl -s http://127.0.0.1:8000/health
```

### 4. Configure Nginx Reverse Proxy (`/etc/nginx/conf.d/movievisionx.conf`) & SELinux

```bash
sudo setsebool -P httpd_can_network_connect true
```

```nginx
server {
    listen 80;
    server_name _;

    location / {
        proxy_pass http://127.0.0.1:8000;
        proxy_set_header Host $host;
        proxy_set_header X-Real-IP $remote_addr;
        proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;
        proxy_set_header X-Forwarded-Proto $scheme;
    }
}
```

*(If `sudo nginx -t` warns about a conflicting default server on port `80`, comment out the default `server { ... }` block in `/etc/nginx/nginx.conf`, then restart Nginx.)*

```bash
sudo nginx -t
sudo systemctl enable --now nginx
curl -s http://localhost/health
```

---

## EC2 Deployment Guide (Ubuntu 24.04 LTS Alternative)

### 1. Install Dependencies & Clone Repository

```bash
sudo apt update && sudo apt install -y git python3 python3-venv python3-pip nginx
sudo mkdir -p /opt/movievisionx
sudo chown -R ubuntu:www-data /opt/movievisionx

git clone https://github.com/Tripura-2007/MOVIE-VISION-X.git /opt/movievisionx
cd /opt/movievisionx

python3 -m venv .venv
source .venv/bin/activate
pip install --upgrade pip
pip install -r requirements.txt
```

### 2. Configure `/etc/movievisionx.env` & Seed Sample Data

```bash
python3 -c "import secrets; print(secrets.token_hex(32))"
sudo cp /opt/movievisionx/.env.example /etc/movievisionx.env
sudo chown root:www-data /etc/movievisionx.env
sudo chmod 640 /etc/movievisionx.env
sudo nano /etc/movievisionx.env
```

Load the environment variables and initialize sample movies + an admin account:

```bash
set -a && source /etc/movievisionx.env && set +a
flask --app app.py seed-movies
flask --app app.py create-admin
```

### 3. Configure `systemd` Service (`/etc/systemd/system/movievisionx.service`)

```ini
[Unit]
Description=Gunicorn service for Movie Vision-X Flask App
After=network.target

[Service]
User=ubuntu
Group=www-data
WorkingDirectory=/opt/movievisionx
EnvironmentFile=/etc/movievisionx.env
Environment="PATH=/opt/movievisionx/.venv/bin"
ExecStart=/opt/movievisionx/.venv/bin/gunicorn --workers 3 --bind unix:/opt/movievisionx/movievisionx.sock -m 007 app:app
Restart=always
RestartSec=5

[Install]
WantedBy=multi-user.target
```

Enable and start Gunicorn:

```bash
sudo systemctl daemon-reload
sudo systemctl enable movievisionx
sudo systemctl start movievisionx
sudo systemctl status movievisionx --no-pager
```

### 4. Configure Nginx Reverse Proxy (`/etc/nginx/sites-available/movievisionx`)

```nginx
server {
    listen 80;
    server_name _;

    location / {
        include proxy_params;
        proxy_pass http://unix:/opt/movievisionx/movievisionx.sock;
    }
}
```

Enable the site, verify Nginx syntax, and test `/health`:

```bash
sudo ln -s /etc/nginx/sites-available/movievisionx /etc/nginx/sites-enabled/
sudo rm -f /etc/nginx/sites-enabled/default
sudo nginx -t
sudo systemctl restart nginx
curl -s http://localhost/health
```

### 5. Updating After Code Changes

```bash
cd /opt/movievisionx
git pull origin main
source .venv/bin/activate && pip install -r requirements.txt
sudo systemctl restart movievisionx
```

---

## Troubleshooting

- **`502 Bad Gateway`**: Check `sudo systemctl status movievisionx` and `sudo journalctl -u movievisionx -n 50 --no-pager`; confirm `Group=www-data` and `-m 007` on the Unix socket.
- **`AccessDeniedException`**: Confirm `MovieVisionX-EC2-Role` is attached to the EC2 instance and `<REGION>` / `<ACCOUNT_ID>` match your DynamoDB tables and SNS topic ARN.
- **`ResourceNotFoundException` / GSI error**: Verify table names (`MovieVisionX_Users`, `MovieVisionX_Movies`, `MovieVisionX_Bookings`) and GSI `user_email-index` exist in the same Region configured in `/etc/movievisionx.env`.
- **SNS Email Not Received**: SNS topics deliver only to *confirmed* subscribers. Open the `AWS Notification - Subscription Confirmation` email (check spam) and click **Confirm subscription** within 48 hours.
