"""
Movie Vision-X (Movie Magic) - Cloud-Based Movie Ticket Booking System
Single-file Flask backend integrated with Amazon DynamoDB and Amazon SNS.
Designed to run on Amazon EC2 using an IAM Instance Profile (no hardcoded AWS keys).
"""

import logging
import os
import re
import secrets
import uuid
from datetime import datetime, timezone
from decimal import Decimal
from functools import wraps

import boto3
import click
from boto3.dynamodb.conditions import Key
from botocore.exceptions import BotoCoreError, ClientError
from dotenv import load_dotenv
from flask import (
    Flask,
    abort,
    flash,
    jsonify,
    redirect,
    render_template,
    request,
    session,
    url_for,
)
from werkzeug.security import check_password_hash, generate_password_hash

# Load .env file when running locally (in production, systemd EnvironmentFile provides env vars)
load_dotenv()

# ---------------------------------------------------------------------------
# Logging Configuration
# ---------------------------------------------------------------------------
logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO").upper(),
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("movievisionx")

# ---------------------------------------------------------------------------
# Flask Application & Security Configuration
# ---------------------------------------------------------------------------
app = Flask(__name__)

_secret_key = os.getenv("FLASK_SECRET_KEY", "").strip()
if not _secret_key:
    # Generate an ephemeral key only for local dev/import if env var is missing;
    # production systemd deployments MUST set FLASK_SECRET_KEY in /etc/movievisionx.env.
    logger.warning(
        "FLASK_SECRET_KEY is not set; using an ephemeral key. "
        "Set FLASK_SECRET_KEY in production so sessions persist across workers."
    )
    _secret_key = secrets.token_hex(32)

app.config.update(
    SECRET_KEY=_secret_key,
    SESSION_COOKIE_HTTPONLY=True,
    SESSION_COOKIE_SAMESITE="Lax",
    SESSION_COOKIE_SECURE=os.getenv("SESSION_COOKIE_SECURE", "false").lower() == "true",
)

# ---------------------------------------------------------------------------
# AWS Configuration & Clients (Credentials come from EC2 IAM Instance Profile)
# ---------------------------------------------------------------------------
AWS_REGION = os.getenv("AWS_REGION", "us-east-1").strip() or "us-east-1"
USERS_TABLE_NAME = os.getenv("DYNAMODB_USERS_TABLE", "MovieVisionX_Users").strip()
MOVIES_TABLE_NAME = os.getenv("DYNAMODB_MOVIES_TABLE", "MovieVisionX_Movies").strip()
BOOKINGS_TABLE_NAME = os.getenv("DYNAMODB_BOOKINGS_TABLE", "MovieVisionX_Bookings").strip()
BOOKINGS_USER_INDEX = os.getenv("DYNAMODB_BOOKINGS_USER_INDEX", "user_email-index").strip()
SNS_TOPIC_ARN = os.getenv("SNS_TOPIC_ARN", "").strip()

SEAT_ROWS = ["A", "B", "C", "D", "E"]
SEAT_COLS = [1, 2, 3, 4, 5, 6, 7, 8]
ALL_SEATS = [f"{r}{c}" for r in SEAT_ROWS for c in SEAT_COLS]
MAX_SEATS_PER_BOOKING = 10

EMAIL_REGEX = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")


def get_dynamodb_resource():
    """Return a Boto3 DynamoDB resource for high-level operations."""
    return boto3.resource("dynamodb", region_name=AWS_REGION)


def get_dynamodb_client():
    """Return a Boto3 low-level DynamoDB client for TransactWriteItems."""
    return boto3.client("dynamodb", region_name=AWS_REGION)


def get_sns_client():
    """Return a Boto3 SNS client."""
    return boto3.client("sns", region_name=AWS_REGION)


# ---------------------------------------------------------------------------
# CSRF Protection & Context Processors
# ---------------------------------------------------------------------------
def generate_csrf_token() -> str:
    """Return or create a per-session CSRF token."""
    token = session.get("_csrf_token")
    if not token:
        token = secrets.token_urlsafe(32)
        session["_csrf_token"] = token
    return token


app.jinja_env.globals["csrf_token"] = generate_csrf_token


@app.before_request
def validate_csrf():
    """Protect all state-changing HTTP requests against CSRF."""
    if request.method in ("POST", "PUT", "PATCH", "DELETE"):
        session_token = session.get("_csrf_token")
        form_token = request.form.get("csrf_token") or request.headers.get("X-CSRF-Token")
        if not session_token or not form_token or not secrets.compare_digest(session_token, form_token):
            logger.warning("CSRF validation failed on %s %s", request.method, request.path)
            abort(403, description="Invalid or missing security token. Please refresh and try again.")


@app.context_processor
def inject_globals():
    """Inject shared navigation variables into all Jinja templates."""
    return {
        "current_user": {
            "email": session.get("user_email"),
            "name": session.get("user_name"),
            "role": session.get("user_role"),
            "city": session.get("user_city"),
        }
        if session.get("user_email")
        else None,
        "aws_region": AWS_REGION,
        "sns_configured": bool(SNS_TOPIC_ARN),
    }


# ---------------------------------------------------------------------------
# Authentication & Authorization Decorators
# ---------------------------------------------------------------------------
def login_required(view):
    """Require an authenticated user session."""
    @wraps(view)
    def wrapped(*args, **kwargs):
        if not session.get("user_email"):
            flash("Please log in to continue.", "warning")
            return redirect(url_for("login", next=request.path))
        return view(*args, **kwargs)

    return wrapped


def admin_required(view):
    """Require an authenticated admin user."""
    @wraps(view)
    def wrapped(*args, **kwargs):
        if not session.get("user_email"):
            flash("Please log in as an administrator.", "warning")
            return redirect(url_for("login", next=request.path))
        if session.get("user_role") != "admin":
            abort(403, description="Administrator access is required for this page.")
        return view(*args, **kwargs)

    return wrapped


# ---------------------------------------------------------------------------
# DynamoDB Helpers (Pagination & Formatting)
# ---------------------------------------------------------------------------
def scan_all_movies() -> list[dict]:
    """Scan all movies from DynamoDB with full LastEvaluatedKey pagination."""
    table = get_dynamodb_resource().Table(MOVIES_TABLE_NAME)
    items: list[dict] = []
    scan_kwargs: dict = {}

    while True:
        response = table.scan(**scan_kwargs)
        items.extend(response.get("Items", []))
        last_key = response.get("LastEvaluatedKey")
        if not last_key:
            break
        scan_kwargs["ExclusiveStartKey"] = last_key

    items.sort(key=lambda m: (m.get("show_date", ""), m.get("show_time", ""), m.get("title", "")))
    return items


def query_user_bookings(user_email: str) -> list[dict]:
    """Query bookings for a user via the user_email-index GSI with pagination."""
    table = get_dynamodb_resource().Table(BOOKINGS_TABLE_NAME)
    items: list[dict] = []
    query_kwargs = {
        "IndexName": BOOKINGS_USER_INDEX,
        "KeyConditionExpression": Key("user_email").eq(user_email),
        "ScanIndexForward": False,  # Newest first by created_at sort key
    }

    while True:
        response = table.query(**query_kwargs)
        items.extend(response.get("Items", []))
        last_key = response.get("LastEvaluatedKey")
        if not last_key:
            break
        query_kwargs["ExclusiveStartKey"] = last_key

    return items


def normalize_movie(movie: dict) -> dict:
    """Ensure movie fields have consistent Python types for templates."""
    seat_map = movie.get("seat_map") or {}
    total_seats = int(movie.get("total_seats", len(ALL_SEATS)))
    available_seats = int(movie.get("available_seats", max(0, total_seats - len(seat_map))))
    price = float(movie.get("price", Decimal("12.00")))
    return {
        "movie_id": movie["movie_id"],
        "title": movie.get("title", "Untitled Movie"),
        "genre": movie.get("genre", "General"),
        "city": movie.get("city", "Unknown"),
        "theater": movie.get("theater", "Main Screen"),
        "show_date": movie.get("show_date", ""),
        "show_time": movie.get("show_time", ""),
        "language": movie.get("language", "English"),
        "duration_mins": int(movie.get("duration_mins", 120)),
        "price": price,
        "total_seats": total_seats,
        "available_seats": available_seats,
        "booked_seats": sorted(seat_map.keys()),
        "description": movie.get("description", ""),
    }


def mask_email(email: str) -> str:
    """Return a privacy-preserving masked email for shared SNS broadcast messages."""
    local, _, domain = email.partition("@")
    if not domain:
        return "customer"
    visible = local[:2] if len(local) > 2 else local[:1]
    return f"{visible}***@{domain}"


# ---------------------------------------------------------------------------
# SNS Notification Helper
# ---------------------------------------------------------------------------
def publish_booking_notification(booking: dict, event_label: str = "CONFIRMED") -> tuple[str, str]:
    """
    Publish a non-sensitive booking notification to the configured SNS topic.

    Note on Amazon SNS behavior:
    - An SNS topic fans out messages to ALL confirmed subscribers on that topic.
    - Never include sensitive PII (passwords, full profiles, payment details).
    - Successful publish() means Amazon SNS *accepted* the message (returns MessageId);
      actual email delivery depends on confirmed subscriber status and recipient mail servers.
    """
    if not SNS_TOPIC_ARN:
        logger.warning("SNS_TOPIC_ARN is not configured; skipping SNS publish for %s", booking["booking_id"])
        return "SKIPPED_NO_TOPIC", ""

    seats_str = ", ".join(booking["seats"])
    subject = f"Movie Vision-X Booking {event_label}: {booking['movie_title']} ({booking['booking_id']})"
    # SNS Email subjects must be <= 100 ASCII characters without newlines
    subject = subject.replace("\n", " ").replace("\r", " ")[:98]

    message_lines = [
        f"Movie Vision-X Ticket {event_label}",
        "----------------------------------------",
        f"Booking ID : {booking['booking_id']}",
        f"Status     : {event_label}",
        f"Movie      : {booking['movie_title']}",
        f"Theater    : {booking['theater']} ({booking['city']})",
        f"Showtime   : {booking['show_date']} at {booking['show_time']}",
        f"Seats      : {seats_str} ({booking['seat_count']} ticket(s))",
        f"Total      : ${booking['total_amount']}",
        f"Account    : {mask_email(booking['user_email'])}",
        "",
        "Thank you for booking with Movie Vision-X!",
    ]

    try:
        sns = get_sns_client()
        response = sns.publish(
            TopicArn=SNS_TOPIC_ARN,
            Subject=subject,
            Message="\n".join(message_lines),
        )
        message_id = response.get("MessageId", "")
        logger.info("SNS accepted %s notification for booking %s (MessageId=%s)", event_label, booking["booking_id"], message_id)
        return "ACCEPTED_BY_SNS", message_id
    except (ClientError, BotoCoreError) as exc:
        error_code = exc.response["Error"]["Code"] if isinstance(exc, ClientError) else type(exc).__name__
        logger.error("SNS publish failed for booking %s (%s)", booking["booking_id"], error_code)
        return "NOTIFICATION_FAILED", ""


# ---------------------------------------------------------------------------
# Routes: Health Check & Public Movie Catalog
# ---------------------------------------------------------------------------
@app.route("/health", methods=["GET"])
def health():
    """Simple health check endpoint for EC2 / Nginx verification."""
    return jsonify(
        {
            "status": "ok",
            "service": "MovieVisionX",
            "region": AWS_REGION,
            "sns_configured": bool(SNS_TOPIC_ARN),
        }
    ), 200


@app.route("/", methods=["GET"])
def index():
    """Browse and search movies by title/theater, city, and genre."""
    search_query = request.args.get("q", "").strip()
    selected_city = request.args.get("city", "").strip()
    selected_genre = request.args.get("genre", "").strip()

    movies = []
    cities = []
    genres = []
    db_error = None

    try:
        raw_movies = scan_all_movies()
        normalized = [normalize_movie(m) for m in raw_movies]
        cities = sorted({m["city"] for m in normalized if m["city"]})
        genres = sorted({m["genre"] for m in normalized if m["genre"]})

        q_lower = search_query.lower()
        for m in normalized:
            if selected_city and m["city"].lower() != selected_city.lower():
                continue
            if selected_genre and m["genre"].lower() != selected_genre.lower():
                continue
            if q_lower and q_lower not in m["title"].lower() and q_lower not in m["theater"].lower():
                continue
            movies.append(m)
    except (ClientError, BotoCoreError) as exc:
        error_code = exc.response["Error"]["Code"] if isinstance(exc, ClientError) else type(exc).__name__
        logger.error("Failed to load movies from DynamoDB (%s)", error_code)
        db_error = "Unable to load showtimes from DynamoDB right now. Verify table setup and IAM permissions."

    return render_template(
        "index.html",
        movies=movies,
        cities=cities,
        genres=genres,
        search_query=search_query,
        selected_city=selected_city,
        selected_genre=selected_genre,
        db_error=db_error,
    )


# ---------------------------------------------------------------------------
# Routes: Authentication (Register, Login, Logout)
# ---------------------------------------------------------------------------
@app.route("/register", methods=["GET", "POST"])
def register():
    """Register a new moviegoer account in DynamoDB using conditional PutItem."""
    if session.get("user_email"):
        return redirect(url_for("index"))

    if request.method == "POST":
        full_name = request.form.get("full_name", "").strip()
        email = request.form.get("email", "").strip().lower()
        city = request.form.get("city", "").strip()
        password = request.form.get("password", "")
        confirm_password = request.form.get("confirm_password", "")

        errors = []
        if len(full_name) < 2 or len(full_name) > 80:
            errors.append("Full name must be between 2 and 80 characters.")
        if not EMAIL_REGEX.match(email):
            errors.append("Please enter a valid email address.")
        if len(city) < 2 or len(city) > 50:
            errors.append("Please enter your preferred city.")
        if len(password) < 8:
            errors.append("Password must be at least 8 characters long.")
        if password != confirm_password:
            errors.append("Passwords do not match.")

        if errors:
            for err in errors:
                flash(err, "danger")
            return render_template("register.html", full_name=full_name, email=email, city=city), 400

        users_table = get_dynamodb_resource().Table(USERS_TABLE_NAME)
        now_iso = datetime.now(timezone.utc).isoformat()
        password_hash = generate_password_hash(password)

        try:
            users_table.put_item(
                Item={
                    "email": email,
                    "user_id": str(uuid.uuid4()),
                    "full_name": full_name,
                    "city": city,
                    "password_hash": password_hash,
                    "role": "user",
                    "created_at": now_iso,
                },
                ConditionExpression="attribute_not_exists(email)",
            )
            logger.info("Registered new user account")
            flash("Account created successfully! Please log in.", "success")
            return redirect(url_for("login"))
        except ClientError as exc:
            code = exc.response["Error"]["Code"]
            if code == "ConditionalCheckFailedException":
                flash("An account with that email already exists. Please log in.", "warning")
                return render_template("register.html", full_name=full_name, email=email, city=city), 409
            logger.error("DynamoDB registration error (%s)", code)
            flash("Could not create account due to a database error. Please try again.", "danger")
            return render_template("register.html", full_name=full_name, email=email, city=city), 500
        except BotoCoreError as exc:
            logger.error("AWS connection error during registration (%s)", type(exc).__name__)
            flash("Unable to reach AWS DynamoDB. Check EC2 IAM role and network configuration.", "danger")
            return render_template("register.html", full_name=full_name, email=email, city=city), 500

    return render_template("register.html", full_name="", email="", city="")


@app.route("/login", methods=["GET", "POST"])
def login():
    """Authenticate an existing user against DynamoDB."""
    if session.get("user_email"):
        return redirect(url_for("dashboard"))

    if request.method == "POST":
        email = request.form.get("email", "").strip().lower()
        password = request.form.get("password", "")
        next_url = request.args.get("next", "")

        if not email or not password:
            flash("Email and password are required.", "danger")
            return render_template("login.html", email=email), 400

        try:
            users_table = get_dynamodb_resource().Table(USERS_TABLE_NAME)
            response = users_table.get_item(Key={"email": email})
            user = response.get("Item")
        except (ClientError, BotoCoreError) as exc:
            code = exc.response["Error"]["Code"] if isinstance(exc, ClientError) else type(exc).__name__
            logger.error("DynamoDB login lookup failed (%s)", code)
            flash("Authentication service unavailable. Please check DynamoDB connectivity.", "danger")
            return render_template("login.html", email=email), 500

        if not user or not check_password_hash(user.get("password_hash", ""), password):
            flash("Invalid email or password.", "danger")
            return render_template("login.html", email=email), 401

        # Rotate session CSRF token on login and store user identity
        session.clear()
        session["_csrf_token"] = secrets.token_urlsafe(32)
        session["user_email"] = user["email"]
        session["user_name"] = user.get("full_name", "Moviegoer")
        session["user_role"] = user.get("role", "user")
        session["user_city"] = user.get("city", "")

        flash(f"Welcome back, {session['user_name']}!", "success")
        # Prevent open redirects by allowing only local paths
        if next_url and next_url.startswith("/") and not next_url.startswith("//"):
            return redirect(next_url)
        return redirect(url_for("index"))

    return render_template("login.html", email="")


@app.route("/logout", methods=["POST"])
def logout():
    """Log out the current user cleanly."""
    session.clear()
    flash("You have been logged out.", "info")
    return redirect(url_for("index"))


# ---------------------------------------------------------------------------
# Routes: Movie Details, Seat Selection & Atomic Transactional Booking
# ---------------------------------------------------------------------------
@app.route("/movies/<movie_id>", methods=["GET"])
def movie_detail(movie_id: str):
    """Display showtime details and interactive seat availability map."""
    try:
        movies_table = get_dynamodb_resource().Table(MOVIES_TABLE_NAME)
        response = movies_table.get_item(Key={"movie_id": movie_id})
        raw_movie = response.get("Item")
    except (ClientError, BotoCoreError) as exc:
        code = exc.response["Error"]["Code"] if isinstance(exc, ClientError) else type(exc).__name__
        logger.error("Failed to fetch movie %s (%s)", movie_id, code)
        flash("Unable to load movie details from DynamoDB.", "danger")
        return redirect(url_for("index"))

    if not raw_movie:
        abort(404, description="Movie showtime not found.")

    movie = normalize_movie(raw_movie)
    return render_template(
        "movie_detail.html",
        movie=movie,
        seat_rows=SEAT_ROWS,
        seat_cols=SEAT_COLS,
        booked_set=set(movie["booked_seats"]),
        max_seats=MAX_SEATS_PER_BOOKING,
    )


@app.route("/movies/<movie_id>/book", methods=["POST"])
@login_required
def book_tickets(movie_id: str):
    """
    Atomically reserve selected seats and create a booking record using
    DynamoDB TransactWriteItems, then publish an SNS confirmation notification.
    """
    selected_seats = sorted({s.strip().upper() for s in request.form.getlist("seats") if s.strip()})

    if not selected_seats:
        flash("Please select at least one seat before booking.", "warning")
        return redirect(url_for("movie_detail", movie_id=movie_id))

    if len(selected_seats) > MAX_SEATS_PER_BOOKING:
        flash(f"You can book at most {MAX_SEATS_PER_BOOKING} seats per transaction.", "danger")
        return redirect(url_for("movie_detail", movie_id=movie_id))

    invalid_seats = [s for s in selected_seats if s not in ALL_SEATS]
    if invalid_seats:
        flash("Invalid seat selection submitted.", "danger")
        return redirect(url_for("movie_detail", movie_id=movie_id))

    # Fetch movie metadata for pricing and display details
    try:
        movies_table = get_dynamodb_resource().Table(MOVIES_TABLE_NAME)
        movie_resp = movies_table.get_item(Key={"movie_id": movie_id})
        raw_movie = movie_resp.get("Item")
    except (ClientError, BotoCoreError) as exc:
        code = exc.response["Error"]["Code"] if isinstance(exc, ClientError) else type(exc).__name__
        logger.error("DynamoDB lookup failed before booking movie %s (%s)", movie_id, code)
        flash("Could not verify showtime availability. Please try again.", "danger")
        return redirect(url_for("movie_detail", movie_id=movie_id))

    if not raw_movie:
        abort(404, description="Movie showtime not found.")

    unit_price = Decimal(str(raw_movie.get("price", "12.00")))
    total_amount = (unit_price * Decimal(len(selected_seats))).quantize(Decimal("0.01"))
    booking_id = f"MVX-{datetime.now(timezone.utc).strftime('%Y%m%d')}-{secrets.token_hex(3).upper()}"
    created_at = datetime.now(timezone.utc).isoformat()
    user_email = session["user_email"]

    # Build atomic DynamoDB expressions so double-booking a seat is impossible
    expr_attr_names = {}
    expr_attr_values = {
        ":bk": {"S": booking_id},
        ":cnt": {"N": str(len(selected_seats))},
    }
    set_clauses = []
    seat_conditions = ["attribute_exists(movie_id)", "available_seats >= :cnt"]

    for idx, seat in enumerate(selected_seats):
        placeholder = f"#s{idx}"
        expr_attr_names[placeholder] = seat
        set_clauses.append(f"seat_map.{placeholder} = :bk")
        seat_conditions.append(f"attribute_not_exists(seat_map.{placeholder})")

    update_expression = f"SET {', '.join(set_clauses)}, available_seats = available_seats - :cnt"
    condition_expression = " AND ".join(seat_conditions)

    ddb_client = get_dynamodb_client()
    try:
        ddb_client.transact_write_items(
            TransactItems=[
                {
                    "Update": {
                        "TableName": MOVIES_TABLE_NAME,
                        "Key": {"movie_id": {"S": movie_id}},
                        "UpdateExpression": update_expression,
                        "ConditionExpression": condition_expression,
                        "ExpressionAttributeNames": expr_attr_names,
                        "ExpressionAttributeValues": expr_attr_values,
                    }
                },
                {
                    "Put": {
                        "TableName": BOOKINGS_TABLE_NAME,
                        "Item": {
                            "booking_id": {"S": booking_id},
                            "user_email": {"S": user_email},
                            "movie_id": {"S": movie_id},
                            "movie_title": {"S": raw_movie.get("title", "Movie")},
                            "theater": {"S": raw_movie.get("theater", "")},
                            "city": {"S": raw_movie.get("city", "")},
                            "show_date": {"S": raw_movie.get("show_date", "")},
                            "show_time": {"S": raw_movie.get("show_time", "")},
                            "seats": {"L": [{"S": s} for s in selected_seats]},
                            "seat_count": {"N": str(len(selected_seats))},
                            "total_amount": {"N": str(total_amount)},
                            "status": {"S": "CONFIRMED"},
                            "sns_status": {"S": "PENDING"},
                            "sns_message_id": {"S": ""},
                            "created_at": {"S": created_at},
                        },
                        "ConditionExpression": "attribute_not_exists(booking_id)",
                    }
                },
            ]
        )
    except ClientError as exc:
        code = exc.response["Error"]["Code"]
        if code == "TransactionCanceledException":
            logger.info("Booking conflict on movie %s for seats %s", movie_id, selected_seats)
            flash(
                "One or more selected seats were just booked by another user or are no longer available. "
                "Please select different seats.",
                "warning",
            )
            return redirect(url_for("movie_detail", movie_id=movie_id))
        logger.error("DynamoDB transaction failed for movie %s (%s)", movie_id, code)
        flash("Booking failed due to a database error. No seats were charged.", "danger")
        return redirect(url_for("movie_detail", movie_id=movie_id))
    except BotoCoreError as exc:
        logger.error("AWS error during booking transaction (%s)", type(exc).__name__)
        flash("Unable to reach DynamoDB to complete your booking. Please try again.", "danger")
        return redirect(url_for("movie_detail", movie_id=movie_id))

    logger.info("Booking %s confirmed in DynamoDB for movie %s", booking_id, movie_id)

    # Publish confirmation notification via Amazon SNS (non-fatal if SNS fails)
    booking_summary = {
        "booking_id": booking_id,
        "user_email": user_email,
        "movie_title": raw_movie.get("title", "Movie"),
        "theater": raw_movie.get("theater", ""),
        "city": raw_movie.get("city", ""),
        "show_date": raw_movie.get("show_date", ""),
        "show_time": raw_movie.get("show_time", ""),
        "seats": selected_seats,
        "seat_count": len(selected_seats),
        "total_amount": str(total_amount),
    }
    sns_status, sns_message_id = publish_booking_notification(booking_summary, "CONFIRMED")

    # Best-effort update of SNS status on the booking item
    try:
        bookings_table = get_dynamodb_resource().Table(BOOKINGS_TABLE_NAME)
        bookings_table.update_item(
            Key={"booking_id": booking_id},
            UpdateExpression="SET sns_status = :st, sns_message_id = :mid",
            ExpressionAttributeValues={":st": sns_status, ":mid": sns_message_id},
        )
    except (ClientError, BotoCoreError) as exc:
        logger.warning("Could not update SNS metadata on booking %s (%s)", booking_id, type(exc).__name__)

    if sns_status == "ACCEPTED_BY_SNS":
        flash(
            "Booking saved in DynamoDB and confirmation accepted by Amazon SNS. "
            "Confirmed SNS topic subscribers will receive the email alert.",
            "success",
        )
    elif sns_status == "SKIPPED_NO_TOPIC":
        flash(
            "Booking saved in DynamoDB. SNS notification was skipped because SNS_TOPIC_ARN is not configured.",
            "warning",
        )
    else:
        flash(
            "Your booking is confirmed and saved in DynamoDB, but the Amazon SNS notification failed. "
            "Check IAM sns:Publish permissions and SNS topic configuration.",
            "warning",
        )

    return redirect(url_for("booking_confirmation", booking_id=booking_id))


# ---------------------------------------------------------------------------
# Routes: Booking Receipt, Dashboard & Cancellation
# ---------------------------------------------------------------------------
@app.route("/bookings/<booking_id>", methods=["GET"])
@login_required
def booking_confirmation(booking_id: str):
    """Show a booking confirmation ticket, enforcing record ownership."""
    try:
        bookings_table = get_dynamodb_resource().Table(BOOKINGS_TABLE_NAME)
        response = bookings_table.get_item(Key={"booking_id": booking_id})
        booking = response.get("Item")
    except (ClientError, BotoCoreError) as exc:
        code = exc.response["Error"]["Code"] if isinstance(exc, ClientError) else type(exc).__name__
        logger.error("Failed to fetch booking %s (%s)", booking_id, code)
        flash("Unable to load booking details from DynamoDB.", "danger")
        return redirect(url_for("dashboard"))

    if not booking:
        abort(404, description="Booking not found.")

    if booking.get("user_email") != session.get("user_email") and session.get("user_role") != "admin":
        abort(403, description="You do not have permission to view this booking.")

    return render_template("booking_confirmation.html", booking=booking)


@app.route("/dashboard", methods=["GET"])
@login_required
def dashboard():
    """Display the logged-in user's bookings and SNS subscription helper."""
    bookings = []
    db_error = None
    try:
        bookings = query_user_bookings(session["user_email"])
    except (ClientError, BotoCoreError) as exc:
        code = exc.response["Error"]["Code"] if isinstance(exc, ClientError) else type(exc).__name__
        logger.error("Failed to query bookings for user (%s)", code)
        db_error = "Could not load your bookings from DynamoDB. Ensure the user_email-index GSI exists."

    return render_template("dashboard.html", bookings=bookings, db_error=db_error)


@app.route("/bookings/<booking_id>/cancel", methods=["POST"])
@login_required
def cancel_booking(booking_id: str):
    """Cancel a confirmed booking and atomically release seats in DynamoDB."""
    try:
        bookings_table = get_dynamodb_resource().Table(BOOKINGS_TABLE_NAME)
        booking = bookings_table.get_item(Key={"booking_id": booking_id}).get("Item")
    except (ClientError, BotoCoreError) as exc:
        logger.error("Lookup failed during cancel for %s (%s)", booking_id, type(exc).__name__)
        flash("Unable to retrieve booking for cancellation.", "danger")
        return redirect(url_for("dashboard"))

    if not booking:
        abort(404, description="Booking not found.")

    if booking.get("user_email") != session.get("user_email") and session.get("user_role") != "admin":
        abort(403, description="You are not authorized to cancel this booking.")

    if booking.get("status") != "CONFIRMED":
        flash("Only confirmed bookings can be cancelled.", "warning")
        return redirect(url_for("dashboard"))

    seats = list(booking.get("seats", []))
    movie_id = booking["movie_id"]
    expr_attr_names = {}
    remove_clauses = []
    for idx, seat in enumerate(seats):
        placeholder = f"#s{idx}"
        expr_attr_names[placeholder] = seat
        remove_clauses.append(f"seat_map.{placeholder}")

    movie_update = f"SET available_seats = available_seats + :cnt"
    if remove_clauses:
        movie_update += f" REMOVE {', '.join(remove_clauses)}"

    ddb_client = get_dynamodb_client()
    try:
        ddb_client.transact_write_items(
            TransactItems=[
                {
                    "Update": {
                        "TableName": BOOKINGS_TABLE_NAME,
                        "Key": {"booking_id": {"S": booking_id}},
                        "UpdateExpression": "SET #st = :cancelled, cancelled_at = :ts",
                        "ConditionExpression": "#st = :confirmed",
                        "ExpressionAttributeNames": {"#st": "status"},
                        "ExpressionAttributeValues": {
                            ":cancelled": {"S": "CANCELLED"},
                            ":confirmed": {"S": "CONFIRMED"},
                            ":ts": {"S": datetime.now(timezone.utc).isoformat()},
                        },
                    }
                },
                {
                    "Update": {
                        "TableName": MOVIES_TABLE_NAME,
                        "Key": {"movie_id": {"S": movie_id}},
                        "UpdateExpression": movie_update,
                        "ConditionExpression": "attribute_exists(movie_id)",
                        **(
                            {"ExpressionAttributeNames": expr_attr_names}
                            if expr_attr_names
                            else {}
                        ),
                        "ExpressionAttributeValues": {":cnt": {"N": str(len(seats))}},
                    }
                },
            ]
        )
    except ClientError as exc:
        code = exc.response["Error"]["Code"]
        logger.error("Cancel transaction failed for %s (%s)", booking_id, code)
        flash("Could not cancel booking right now. Please refresh and try again.", "danger")
        return redirect(url_for("dashboard"))

    booking_summary = {
        "booking_id": booking_id,
        "user_email": booking["user_email"],
        "movie_title": booking.get("movie_title", "Movie"),
        "theater": booking.get("theater", ""),
        "city": booking.get("city", ""),
        "show_date": booking.get("show_date", ""),
        "show_time": booking.get("show_time", ""),
        "seats": seats,
        "seat_count": len(seats),
        "total_amount": str(booking.get("total_amount", "0.00")),
    }
    publish_booking_notification(booking_summary, "CANCELLED")
    flash(f"Booking {booking_id} has been cancelled and seats were released.", "info")
    return redirect(url_for("dashboard"))


@app.route("/notifications/subscribe", methods=["POST"])
@login_required
def subscribe_sns():
    """
    Request an Amazon SNS email subscription for the logged-in user's email.
    AWS sets the subscription to PendingConfirmation until the user clicks
    the confirmation link sent to their inbox (expires after 48 hours).
    """
    if not SNS_TOPIC_ARN:
        flash("SNS_TOPIC_ARN is not configured on this server.", "warning")
        return redirect(url_for("dashboard"))

    user_email = session["user_email"]
    try:
        sns = get_sns_client()
        sns.subscribe(
            TopicArn=SNS_TOPIC_ARN,
            Protocol="email",
            Endpoint=user_email,
        )
        logger.info("Initiated SNS email subscription request")
        flash(
            f"Subscription request sent to {user_email}. Check your inbox (and spam folder) for "
            "'AWS Notification - Subscription Confirmation' and click 'Confirm subscription' within 48 hours.",
            "success",
        )
    except (ClientError, BotoCoreError) as exc:
        code = exc.response["Error"]["Code"] if isinstance(exc, ClientError) else type(exc).__name__
        logger.error("SNS subscribe failed (%s)", code)
        flash(
            "Could not create SNS email subscription. Verify sns:Subscribe permission on the EC2 IAM role.",
            "danger",
        )

    return redirect(url_for("dashboard"))


# ---------------------------------------------------------------------------
# Routes: Admin Panel (Create & Remove Showtimes)
# ---------------------------------------------------------------------------
@app.route("/admin", methods=["GET"])
@admin_required
def admin_panel():
    """Render the administrator showtime management dashboard."""
    movies = []
    try:
        movies = [normalize_movie(m) for m in scan_all_movies()]
    except (ClientError, BotoCoreError) as exc:
        logger.error("Admin movie scan failed (%s)", type(exc).__name__)
        flash("Unable to load movies from DynamoDB.", "danger")
    return render_template("admin.html", movies=movies)


@app.route("/admin/movies/add", methods=["POST"])
@admin_required
def admin_add_movie():
    """Add a new movie showtime to DynamoDB."""
    title = request.form.get("title", "").strip()
    genre = request.form.get("genre", "").strip()
    city = request.form.get("city", "").strip()
    theater = request.form.get("theater", "").strip()
    show_date = request.form.get("show_date", "").strip()
    show_time = request.form.get("show_time", "").strip()
    language = request.form.get("language", "English").strip() or "English"
    description = request.form.get("description", "").strip()

    try:
        duration_mins = int(request.form.get("duration_mins", "120"))
        price = Decimal(request.form.get("price", "12.00")).quantize(Decimal("0.01"))
    except Exception:
        flash("Duration must be an integer and price must be a valid decimal amount.", "danger")
        return redirect(url_for("admin_panel"))

    if not all([title, genre, city, theater, show_date, show_time]) or duration_mins <= 0 or price <= 0:
        flash("All required showtime fields must be filled with valid positive values.", "danger")
        return redirect(url_for("admin_panel"))

    movie_id = f"MOV-{secrets.token_hex(3).upper()}"
    try:
        movies_table = get_dynamodb_resource().Table(MOVIES_TABLE_NAME)
        movies_table.put_item(
            Item={
                "movie_id": movie_id,
                "title": title,
                "genre": genre,
                "city": city,
                "theater": theater,
                "show_date": show_date,
                "show_time": show_time,
                "language": language,
                "duration_mins": duration_mins,
                "price": price,
                "total_seats": len(ALL_SEATS),
                "available_seats": len(ALL_SEATS),
                "seat_map": {},
                "description": description,
            },
            ConditionExpression="attribute_not_exists(movie_id)",
        )
        flash(f"Added showtime '{title}' ({movie_id}).", "success")
    except (ClientError, BotoCoreError) as exc:
        logger.error("Admin add movie failed (%s)", type(exc).__name__)
        flash("Failed to save movie showtime to DynamoDB.", "danger")

    return redirect(url_for("admin_panel"))


@app.route("/admin/movies/<movie_id>/delete", methods=["POST"])
@admin_required
def admin_delete_movie(movie_id: str):
    """Delete a movie showtime only if zero seats are currently booked."""
    try:
        movies_table = get_dynamodb_resource().Table(MOVIES_TABLE_NAME)
        movies_table.delete_item(
            Key={"movie_id": movie_id},
            ConditionExpression="available_seats = total_seats",
        )
        flash(f"Deleted showtime {movie_id}.", "info")
    except ClientError as exc:
        code = exc.response["Error"]["Code"]
        if code == "ConditionalCheckFailedException":
            flash("Cannot delete a showtime that already has booked seats.", "warning")
        else:
            logger.error("Admin delete movie failed (%s)", code)
            flash("Could not delete showtime from DynamoDB.", "danger")
    except BotoCoreError as exc:
        logger.error("Admin delete movie error (%s)", type(exc).__name__)
        flash("Could not connect to DynamoDB.", "danger")

    return redirect(url_for("admin_panel"))


# ---------------------------------------------------------------------------
# Error Handlers
# ---------------------------------------------------------------------------
@app.errorhandler(403)
def forbidden(error):
    return render_template("error.html", code=403, title="Access Forbidden", message=error.description), 403


@app.errorhandler(404)
def not_found(error):
    return render_template("error.html", code=404, title="Page Not Found", message=error.description), 404


@app.errorhandler(500)
def server_error(error):
    return render_template(
        "error.html",
        code=500,
        title="Internal Server Error",
        message="An unexpected error occurred. Check the application logs on EC2 for details.",
    ), 500


# ---------------------------------------------------------------------------
# Flask CLI Commands (Run manually on EC2 during setup)
# ---------------------------------------------------------------------------
SAMPLE_MOVIES = [
    {
        "movie_id": "MOV-101",
        "title": "Orbital Horizon",
        "genre": "Sci-Fi",
        "city": "Hyderabad",
        "theater": "Vision-X IMAX Banjara Hills",
        "show_date": "2026-12-20",
        "show_time": "18:30",
        "language": "English",
        "duration_mins": 148,
        "price": Decimal("14.50"),
        "description": "A deep-space rescue crew races against solar storms to restore a failing orbital relay.",
    },
    {
        "movie_id": "MOV-102",
        "title": "Midnight Express 2099",
        "genre": "Action",
        "city": "Bengaluru",
        "theater": "Vision-X Laser Indiranagar",
        "show_date": "2026-12-20",
        "show_time": "20:15",
        "language": "English",
        "duration_mins": 132,
        "price": Decimal("13.00"),
        "description": "An armored maglev courier uncovers a citywide heist while crossing the neon corridor.",
    },
    {
        "movie_id": "MOV-103",
        "title": "Monsoon Letters",
        "genre": "Drama",
        "city": "Mumbai",
        "theater": "Vision-X Heritage Bandra",
        "show_date": "2026-12-21",
        "show_time": "17:00",
        "language": "Hindi",
        "duration_mins": 126,
        "price": Decimal("11.50"),
        "description": "Two architects reconnect through forgotten letters discovered inside a historic theater.",
    },
    {
        "movie_id": "MOV-104",
        "title": "The Cloud Comedian",
        "genre": "Comedy",
        "city": "Hyderabad",
        "theater": "Vision-X Plaza Gachibowli",
        "show_date": "2026-12-21",
        "show_time": "21:00",
        "language": "English",
        "duration_mins": 110,
        "price": Decimal("10.00"),
        "description": "A sleep-deprived systems engineer accidentally livestreams his stand-up rehearsal to millions.",
    },
    {
        "movie_id": "MOV-105",
        "title": "Silent Ledger",
        "genre": "Thriller",
        "city": "Austin",
        "theater": "Vision-X Congress Screen 1",
        "show_date": "2026-12-22",
        "show_time": "19:45",
        "language": "English",
        "duration_mins": 138,
        "price": Decimal("15.00"),
        "description": "A forensic auditor traces an encrypted anomaly across three continents before midnight.",
    },
    {
        "movie_id": "MOV-106",
        "title": "Starlight Encore",
        "genre": "Drama",
        "city": "New York",
        "theater": "Vision-X Midtown Dolby",
        "show_date": "2026-12-22",
        "show_time": "19:00",
        "language": "English",
        "duration_mins": 134,
        "price": Decimal("16.50"),
        "description": "An ensemble prepares one final live concert inside a century-old Broadway venue.",
    },
]


@app.cli.command("seed-movies")
def seed_movies_command():
    """Idempotently insert synthetic sample movies into DynamoDB."""
    movies_table = get_dynamodb_resource().Table(MOVIES_TABLE_NAME)
    inserted = 0
    skipped = 0

    for movie in SAMPLE_MOVIES:
        item = {
            **movie,
            "total_seats": len(ALL_SEATS),
            "available_seats": len(ALL_SEATS),
            "seat_map": {},
        }
        try:
            movies_table.put_item(
                Item=item,
                ConditionExpression="attribute_not_exists(movie_id)",
            )
            inserted += 1
        except ClientError as exc:
            if exc.response["Error"]["Code"] == "ConditionalCheckFailedException":
                skipped += 1
            else:
                raise click.ClickException(f"DynamoDB error: {exc.response['Error']['Message']}")

    click.echo(f"Seed complete: {inserted} inserted, {skipped} already existed.")


@app.cli.command("create-admin")
@click.option("--email", prompt="Admin email", help="Administrator login email")
@click.option("--name", prompt="Full name", help="Administrator display name")
@click.option("--city", default="Hyderabad", prompt="City", help="Default city")
@click.option(
    "--password",
    prompt=True,
    hide_input=True,
    confirmation_prompt=True,
    help="Administrator password (minimum 8 characters)",
)
def create_admin_command(email: str, name: str, city: str, password: str):
    """Securely create an administrator user in DynamoDB."""
    email_clean = email.strip().lower()
    if not EMAIL_REGEX.match(email_clean):
        raise click.ClickException("Invalid email address.")
    if len(password) < 8:
        raise click.ClickException("Password must be at least 8 characters long.")

    users_table = get_dynamodb_resource().Table(USERS_TABLE_NAME)
    try:
        users_table.put_item(
            Item={
                "email": email_clean,
                "user_id": str(uuid.uuid4()),
                "full_name": name.strip(),
                "city": city.strip(),
                "password_hash": generate_password_hash(password),
                "role": "admin",
                "created_at": datetime.now(timezone.utc).isoformat(),
            },
            ConditionExpression="attribute_not_exists(email)",
        )
        click.echo(f"Admin account created for {email_clean}.")
    except ClientError as exc:
        if exc.response["Error"]["Code"] == "ConditionalCheckFailedException":
            raise click.ClickException(f"User {email_clean} already exists.")
        raise click.ClickException(f"DynamoDB error: {exc.response['Error']['Message']}")


if __name__ == "__main__":
    debug_mode = os.getenv("FLASK_DEBUG", "false").lower() == "true"
    port = int(os.getenv("PORT", "5000"))
    app.run(host="127.0.0.1", port=port, debug=debug_mode)
