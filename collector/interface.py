import asyncio, hashlib, logging, secrets, time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import urlsplit
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from aiohttp import web
from argon2 import PasswordHasher
from argon2.exceptions import InvalidHashError, VerificationError, VerifyMismatchError
from jinja2 import Environment, FileSystemLoader, select_autoescape
from psycopg.conninfo import make_conninfo

from assignment_service import assign_sensor_location as persist_sensor_location
from psycopg_pool import AsyncConnectionPool

from config import (
    LOCAL_TZ_NAME,
    UI_ALLOWED_HOSTS,
    UI_ASSIGN_DB_PASSWORD,
    UI_ASSIGN_DB_USER,
    UI_DB_PASSWORD,
    UI_DB_USER,
    UI_HOST,
    UI_PASSWORD_HASH,
    UI_PORT,
    UI_SESSION_IDLE_MINUTES,
    UI_SESSION_MAX_HOURS,
    UI_USERNAME,
)


logger = logging.getLogger("collector.ui")
RESTART_DELAY_SECONDS = 5
SESSION_COOKIE = "tempro_session"
SESSION_COOKIE_PATH = "/"
LOGIN_CSRF_LIFETIME_SECONDS = 600
LOGIN_ATTEMPT_WINDOW_SECONDS = 300
LOGIN_MAX_ATTEMPTS = 5

BASE_DIR = Path(__file__).resolve().parent
TEMPLATE_DIR = BASE_DIR / "templates"
STATIC_DIR = BASE_DIR / "static"

def _template_environment() -> Environment:
    return Environment(
        loader=FileSystemLoader(TEMPLATE_DIR),
        autoescape=select_autoescape(("html", "xml")),
        enable_async=True,
    )

def _session_key(token: str) -> str:
    return hashlib.sha256(token.encode("utf-8")).hexdigest()

def _local_time(value: datetime | None) -> datetime | None:
    if value is None:
        return None
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    try:
        zone = ZoneInfo(LOCAL_TZ_NAME)
    except ZoneInfoNotFoundError:
        logger.warning("Unknown timezone %r; displaying dashboard timestamps in UTC.", LOCAL_TZ_NAME)
        zone = timezone.utc
    return value.astimezone(zone)

def _parse_local_datetime(value: str) -> datetime:
    """Parse an HTML datetime-local value in the configured local timezone.

    Non-existent wall times (spring DST transition) and ambiguous wall times
    (autumn DST transition) are rejected instead of silently shifting the
    effective assignment instant.
    """
    value = (value or "").strip()
    if not value:
        raise ValueError("missing-date")

    try:
        local_naive = datetime.fromisoformat(value)
    except ValueError as exc:
        raise ValueError("invalid-date") from exc

    if local_naive.tzinfo is not None:
        raise ValueError("invalid-date")

    try:
        zone = ZoneInfo(LOCAL_TZ_NAME)
    except ZoneInfoNotFoundError:
        logger.warning("Unknown timezone %r; interpreting assignment dates as UTC.", LOCAL_TZ_NAME)
        zone = timezone.utc

    valid_candidates = []
    for fold in (0, 1):
        candidate = local_naive.replace(tzinfo=zone, fold=fold)
        round_trip = candidate.astimezone(timezone.utc).astimezone(zone)
        if round_trip.replace(tzinfo=None) == local_naive:
            if not any(existing.utcoffset() == candidate.utcoffset() for existing in valid_candidates):
                valid_candidates.append(candidate)

    if not valid_candidates:
        raise ValueError("nonexistent-date")
    if len(valid_candidates) > 1:
        raise ValueError("ambiguous-date")

    return valid_candidates[0]

def _relative_age(value: datetime | None, now: datetime, stale_after_minutes: int | None) -> tuple[str, str]:
    if value is None:
        return "Aucune mesure", "unknown"

    age = max(now - value, timedelta(0))
    seconds = int(age.total_seconds())
    if seconds < 60:
        label = "À l'instant"
    elif seconds < 3600:
        label = f"Il y a {seconds // 60} min"
    elif seconds < 86400:
        hours, minutes = divmod(seconds // 60, 60)
        label = f"Il y a {hours} h {minutes:02d}"
    else:
        label = f"Il y a {seconds // 86400} j"

    if stale_after_minutes is None:
        return label, "unknown"

    state = "recent" if age <= timedelta(minutes=stale_after_minutes) else "stale"
    return label, state

async def healthz(_request: web.Request) -> web.Response:
    """Return the liveness status of the Web interface."""
    return web.json_response({"status": "ok"})

@web.middleware
async def security_headers_middleware(request: web.Request, handler):
    try:
        response = await handler(request)
    except web.HTTPException as exc:
        response = exc

    response.headers.setdefault("X-Content-Type-Options", "nosniff")
    response.headers.setdefault("X-Frame-Options", "DENY")
    response.headers.setdefault("Referrer-Policy", "no-referrer")
    response.headers.setdefault("Permissions-Policy", "camera=(), microphone=(), geolocation=()")
    response.headers.setdefault(
        "Content-Security-Policy",
        "default-src 'self'; style-src 'self'; script-src 'none'; img-src 'self' data:; "
        "connect-src 'self'; object-src 'none'; base-uri 'self'; form-action 'self'; frame-ancestors 'none'",
    )
    if request.path not in {"/healthz"} and not request.path.startswith("/static/"):
        response.headers.setdefault("Cache-Control", "no-store")
    return response

@web.middleware
async def authentication_middleware(request: web.Request, handler):
    host = request.host.partition(":")[0].strip("[]").lower()
    if host not in UI_ALLOWED_HOSTS:
        raise web.HTTPBadRequest(text="Unrecognised Host header.")

    if request.method == "POST":
        origin = request.headers.get("Origin")
        if origin == "null":
            # Opaque origins are accepted only on routes with their own CSRF token checks.
            if request.path not in {"/login", "/logout"} and not request.path.startswith("/assignments/"):
                raise web.HTTPForbidden(text="Origin validation failed.")
        elif origin:
            parsed_origin = urlsplit(origin)
            if parsed_origin.scheme != "http" or parsed_origin.netloc.lower() != request.host.lower():
                raise web.HTTPForbidden(text="Origin validation failed.")

    if request.path == "/healthz" or request.path == "/login" or request.path.startswith("/static/"):
        return await handler(request)

    token = request.cookies.get(SESSION_COOKIE)
    session = None
    if token:
        key = _session_key(token)
        session = request.app["sessions"].get(key)
        now = time.time()
        if session is not None:
            idle_expired = now - session["last_seen"] > UI_SESSION_IDLE_MINUTES * 60
            absolute_expired = now - session["created_at"] > UI_SESSION_MAX_HOURS * 3600
            if idle_expired or absolute_expired:
                request.app["sessions"].pop(key, None)
                session = None
            else:
                session["last_seen"] = now

    if session is None:
        raise web.HTTPFound(location="/login")

    request["session"] = session
    return await handler(request)

def _new_login_csrf(app: web.Application) -> str:
    now = time.time()
    tokens = app["login_csrf"]
    for token, expiry in list(tokens.items()):
        if expiry < now:
            tokens.pop(token, None)
    token = secrets.token_urlsafe(24)
    tokens[token] = now + LOGIN_CSRF_LIFETIME_SECONDS
    return token

def _failed_login_count(app: web.Application, remote: str) -> int:
    now = time.time()
    attempts = [
        attempt
        for attempt in app["login_attempts"].get(remote, [])
        if now - attempt < LOGIN_ATTEMPT_WINDOW_SECONDS
    ]
    app["login_attempts"][remote] = attempts
    return len(attempts)

def _record_failed_login(app: web.Application, remote: str) -> None:
    app["login_attempts"].setdefault(remote, []).append(time.time())

def _prune_expired_sessions(app: web.Application, now: float) -> None:
    idle_limit = UI_SESSION_IDLE_MINUTES * 60
    absolute_limit = UI_SESSION_MAX_HOURS * 3600
    for key, session in list(app["sessions"].items()):
        if now - session["last_seen"] > idle_limit or now - session["created_at"] > absolute_limit:
            app["sessions"].pop(key, None)

def _verify_password(password_hash: str, password: str) -> bool:
    try:
        return PasswordHasher().verify(password_hash, password)
    except (VerifyMismatchError, VerificationError, InvalidHashError):
        return False

async def login_page(request: web.Request) -> web.Response:
    csrf_token = _new_login_csrf(request.app)
    template = request.app["templates"].get_template("login.html")
    html = await template.render_async(
        csrf_token=csrf_token,
        error=request.query.get("error"),
        username=UI_USERNAME,
        auth_configured=bool(UI_PASSWORD_HASH),
    )
    return web.Response(text=html, content_type="text/html")

async def login_submit(request: web.Request) -> web.Response:
    try:
        form = await request.post()
    except (ValueError, web.HTTPRequestEntityTooLarge):
        raise web.HTTPBadRequest(text="Invalid login request.")

    csrf_token = str(form.get("csrf_token", ""))
    expiry = request.app["login_csrf"].pop(csrf_token, None)
    if expiry is None or expiry < time.time():
        raise web.HTTPForbidden(text="Login form expired. Reload the page and try again.")

    if not UI_PASSWORD_HASH:
        raise web.HTTPServiceUnavailable(text="UI_PASSWORD_HASH is not configured.")

    remote = request.remote or "unknown"
    if _failed_login_count(request.app, remote) >= LOGIN_MAX_ATTEMPTS:
        raise web.HTTPTooManyRequests(text="Too many login attempts. Try again in a few minutes.")

    username = str(form.get("username", ""))[:256]
    password = str(form.get("password", ""))[:1024]
    loop = asyncio.get_running_loop()
    password_ok = await loop.run_in_executor(None, _verify_password, UI_PASSWORD_HASH, password)

    if username != UI_USERNAME or not password_ok:
        _record_failed_login(request.app, remote)
        raise web.HTTPFound(location="/login?error=1")

    request.app["login_attempts"].pop(remote, None)
    now = time.time()
    _prune_expired_sessions(request.app, now)
    session_token = secrets.token_urlsafe(32)
    session = {
        "created_at": now,
        "last_seen": now,
        "csrf_token": secrets.token_urlsafe(32),
    }
    request.app["sessions"][_session_key(session_token)] = session

    response = web.HTTPFound(location="/")
    response.set_cookie(
        SESSION_COOKIE,
        session_token,
        max_age=UI_SESSION_MAX_HOURS * 3600,
        httponly=True,
        secure=False,  # HTTP is confined to the Tailscale interface; WireGuard encrypts tailnet traffic.
        samesite="Strict",
        path=SESSION_COOKIE_PATH,
    )
    return response

async def logout(request: web.Request) -> web.Response:
    try:
        form = await request.post()
    except (ValueError, web.HTTPRequestEntityTooLarge):
        raise web.HTTPBadRequest(text="Invalid logout request.")

    supplied_token = str(form.get("csrf_token", ""))
    expected_token = request["session"]["csrf_token"]
    if not secrets.compare_digest(supplied_token, expected_token):
        raise web.HTTPForbidden(text="CSRF validation failed.")

    token = request.cookies.get(SESSION_COOKIE)
    if token:
        request.app["sessions"].pop(_session_key(token), None)

    response = web.HTTPFound(location="/login")
    response.del_cookie(SESSION_COOKIE, path=SESSION_COOKIE_PATH)
    return response

async def _open_readonly_pool(app: web.Application) -> None:
    if not UI_DB_USER or not UI_DB_PASSWORD:
        app["db_error"] = "Compte PostgreSQL en lecture seule non configuré (UI_DB_USER / UI_DB_PASSWORD)."
        logger.warning("[UI] Configure UI_DB_USER and UI_DB_PASSWORD for the dedicated read-only role.")
        return

    import os

    conninfo = make_conninfo(
        host=os.getenv("PG_HOST", "localhost"),
        port=os.getenv("PG_PORT", "5432"),
        dbname=os.getenv("PG_DB", "thermopro"),
        user=UI_DB_USER,
        password=UI_DB_PASSWORD,
    )
    pool = AsyncConnectionPool(conninfo=conninfo, min_size=1, max_size=2, open=False, timeout=5)
    try:
        await pool.open()
        await pool.wait(timeout=5)
    except Exception:
        logger.exception("[UI] Read-only PostgreSQL connection failed.")
        await pool.close()
        app["db_error"] = "Connexion PostgreSQL indisponible. Vérifie le compte UI et consulte les logs."
        return

    app["db_pool"] = pool
    app["db_error"] = None
    logger.info("[UI] Connected to PostgreSQL using the dedicated read-only role.")

async def _ensure_readonly_pool(app: web.Application) -> None:
    if app["db_pool"] is not None and not app["db_pool"].closed:
        return
    async with app["db_lock"]:
        if app["db_pool"] is None or app["db_pool"].closed:
            await _open_readonly_pool(app)

async def _open_assignment_pool(app: web.Application) -> None:
    if not UI_ASSIGN_DB_USER or not UI_ASSIGN_DB_PASSWORD:
        app["assignment_db_error"] = (
            "Compte PostgreSQL de gestion non configuré "
            "(UI_ASSIGN_DB_USER / UI_ASSIGN_DB_PASSWORD)."
        )
        logger.info("[UI] Assignment changes disabled; no dedicated write role configured.")
        return

    import os

    conninfo = make_conninfo(
        host=os.getenv("PG_HOST", "localhost"),
        port=os.getenv("PG_PORT", "5432"),
        dbname=os.getenv("PG_DB", "thermopro"),
        user=UI_ASSIGN_DB_USER,
        password=UI_ASSIGN_DB_PASSWORD,
    )
    pool = AsyncConnectionPool(conninfo=conninfo, min_size=1, max_size=1, open=False, timeout=5)
    try:
        await pool.open()
        await pool.wait(timeout=5)
    except Exception:
        logger.exception("[UI] Assignment PostgreSQL connection failed.")
        await pool.close()
        app["assignment_db_error"] = (
            "Connexion du compte de gestion indisponible. "
            "Vérifie son rôle et consulte les logs."
        )
        return

    app["assignment_db_pool"] = pool
    app["assignment_db_error"] = None
    logger.info("[UI] Connected to PostgreSQL using the restricted assignment role.")

async def _ensure_assignment_pool(app: web.Application) -> None:
    if app["assignment_db_pool"] is not None and not app["assignment_db_pool"].closed:
        return
    async with app["assignment_db_lock"]:
        if app["assignment_db_pool"] is None or app["assignment_db_pool"].closed:
            await _open_assignment_pool(app)

async def _load_dashboard_data(app: web.Application) -> dict:
    await _ensure_readonly_pool(app)
    pool = app["db_pool"]
    if pool is None:
        raise RuntimeError(app["db_error"] or "Read-only PostgreSQL connection unavailable.")

    async with pool.connection() as conn:
        async with conn.cursor() as cur:
            # Defence in depth: every dashboard transaction is explicitly read-only.
            await cur.execute("SET TRANSACTION READ ONLY;")
            await cur.execute(
                """
                SELECT
                    (SELECT COUNT(*) FROM public.sensors),
                    (
                        SELECT COUNT(DISTINCT sensor_id)
                        FROM public.sensor_assignments
                        WHERE assigned_at <= CURRENT_TIMESTAMP
                          AND (removed_at IS NULL OR removed_at > CURRENT_TIMESTAMP)
                    ),
                    (
                        SELECT COUNT(*)
                        FROM public.measures
                        WHERE time >= (CURRENT_TIMESTAMP AT TIME ZONE 'UTC') - INTERVAL '24 hours'
                    ),
                    (SELECT MAX(time) FROM public.measures);
                """
            )
            summary_row = await cur.fetchone()

            await cur.execute(
                """
                SELECT
                    s.id,
                    s.ble_id,
                    s.mac_address,
                    source.brand,
                    source.provider,
                    source.network,
                    source.stale_after_minutes,
                    l.name AS location_name,
                    latest.time,
                    latest.temperature,
                    latest.humidity,
                    latest.battery_raw
                FROM public.sensors AS s
                LEFT JOIN LATERAL (
                    SELECT sa.location_id
                    FROM public.sensor_assignments AS sa
                    WHERE sa.sensor_id = s.id
                      AND sa.assigned_at <= CURRENT_TIMESTAMP
                      AND (sa.removed_at IS NULL OR sa.removed_at > CURRENT_TIMESTAMP)
                    ORDER BY sa.assigned_at DESC
                    LIMIT 1
                ) AS current_assignment ON TRUE
                LEFT JOIN public.locations AS l ON l.id = current_assignment.location_id
                LEFT JOIN LATERAL (
                    SELECT
                        MAX(name) FILTER (WHERE source_type = 'brand') AS brand,
                        MAX(name) FILTER (WHERE source_type = 'provider') AS provider,
                        MAX(name) FILTER (WHERE source_type = 'network') AS network,
                        MIN(stale_after_minutes) FILTER (WHERE stale_after_minutes > 0) AS stale_after_minutes
                    FROM public.sensor_sources
                    WHERE sensor_id = s.id
                ) AS source ON TRUE
                LEFT JOIN LATERAL (
                    SELECT m.time, m.temperature, m.humidity, m.battery_raw
                    FROM public.measures AS m
                    WHERE m.sensor_id = s.id
                    ORDER BY m.time DESC
                    LIMIT 1
                ) AS latest ON TRUE
                ORDER BY l.name NULLS LAST, s.ble_id;
                """
            )
            sensor_rows = await cur.fetchall()

    now = datetime.now(timezone.utc)
    sensors = []
    for row in sensor_rows:
        (
            sensor_id, ble_id, mac_address, source_brand, source_provider,
            source_network, stale_after_minutes, location_name, sample_time,
            temperature, humidity, battery_raw,
        ) = row
        sample_time_utc = sample_time
        sample_time_local = _local_time(sample_time)

        source_label = " · ".join(
            value for value in (source_provider, source_brand, source_network) if value
        ) or "Non renseignée"
        age_label, state = _relative_age(
            sample_time_utc.replace(tzinfo=timezone.utc)
            if sample_time_utc and sample_time_utc.tzinfo is None
            else sample_time_utc,
            now,
            stale_after_minutes,
        )
        sensors.append(
            {
                "id": sensor_id,
                "ble_id": ble_id,
                "mac_address": mac_address,
                "source_label": source_label,
                "stale_after_minutes": stale_after_minutes,
                "location_name": location_name or "Non assigné",
                "temperature": f"{temperature:.1f}" if temperature is not None else "—",
                "humidity": f"{humidity:.1f}" if humidity is not None else "—",
                "battery_raw": battery_raw,
                "sample_time": sample_time_local.strftime("%d/%m/%Y %H:%M:%S") if sample_time_local else "-",
                "age_label": age_label,
                "state": state,
            }
        )

    total_sensors, assigned_sensors, measurements_24h, latest_measurement = summary_row
    latest_local = _local_time(latest_measurement)
    return {
        "summary": {
            "total_sensors": total_sensors,
            "assigned_sensors": assigned_sensors,
            "measurements_24h": measurements_24h,
            "latest_measurement": latest_local.strftime("%d/%m/%Y %H:%M:%S") if latest_local else "Aucune",
        },
        "sensors": sensors,
    }

async def _load_assignments_data(app: web.Application) -> dict:
    await _ensure_readonly_pool(app)
    pool = app["db_pool"]
    if pool is None:
        raise RuntimeError(app["db_error"] or "Read-only PostgreSQL connection unavailable.")

    async with pool.connection() as conn:
        async with conn.cursor() as cur:
            await cur.execute("SET TRANSACTION READ ONLY;")
            await cur.execute(
                """
                SELECT
                    s.id,
                    s.ble_id,
                    s.mac_address,
                    current_assignment.location_id,
                    current_assignment.location_name,
                    current_assignment.assigned_at,
                    latest.time AS latest_measurement
                FROM public.sensors AS s
                LEFT JOIN LATERAL (
                    SELECT sa.location_id, l.name AS location_name, sa.assigned_at
                    FROM public.sensor_assignments AS sa
                    JOIN public.locations AS l ON l.id = sa.location_id
                    WHERE sa.sensor_id = s.id
                      AND sa.assigned_at <= CURRENT_TIMESTAMP
                      AND (sa.removed_at IS NULL OR sa.removed_at > CURRENT_TIMESTAMP)
                    ORDER BY sa.assigned_at DESC
                    LIMIT 1
                ) AS current_assignment ON TRUE
                LEFT JOIN LATERAL (
                    SELECT m.time
                    FROM public.measures AS m
                    WHERE m.sensor_id = s.id
                    ORDER BY m.time DESC
                    LIMIT 1
                ) AS latest ON TRUE
                ORDER BY current_assignment.location_name NULLS LAST, s.ble_id;
                """
            )
            sensor_rows = await cur.fetchall()

            await cur.execute("SELECT id, name FROM public.locations ORDER BY lower(name), name;")
            location_rows = await cur.fetchall()

            await cur.execute(
                """
                SELECT sensor_id, location_name, assigned_at, removed_at
                FROM (
                    SELECT
                        sa.sensor_id,
                        l.name AS location_name,
                        sa.assigned_at,
                        sa.removed_at,
                        ROW_NUMBER() OVER (
                            PARTITION BY sa.sensor_id
                            ORDER BY sa.assigned_at DESC
                        ) AS position
                    FROM public.sensor_assignments AS sa
                    JOIN public.locations AS l ON l.id = sa.location_id
                ) AS history
                WHERE position <= 5
                ORDER BY sensor_id, assigned_at DESC;
                """
            )
            history_rows = await cur.fetchall()

    histories: dict[int, list[dict]] = {}
    for sensor_id, location_name, assigned_at, removed_at in history_rows:
        local_start = _local_time(assigned_at)
        local_end = _local_time(removed_at)
        is_current = (
            assigned_at <= datetime.now(timezone.utc)
            and (removed_at is None or removed_at > datetime.now(timezone.utc))
        )
        end_label = (
            "Planifiée" if assigned_at > datetime.now(timezone.utc)
            else local_end.strftime("%d/%m/%Y %H:%M:%S") if local_end
            else "En cours"
        )
        histories.setdefault(sensor_id, []).append(
            {
                "location_name": location_name,
                "assigned_at": local_start.strftime("%d/%m/%Y %H:%M:%S") if local_start else "—",
                "removed_at": end_label,
                "is_current": is_current,
            }
        )

    sensors = []
    for row in sensor_rows:
        sensor_id, ble_id, mac_address, location_id, location_name, assigned_at, latest = row
        latest_local = _local_time(latest)
        assigned_local = _local_time(assigned_at)
        sensors.append(
            {
                "id": sensor_id,
                "ble_id": ble_id,
                "mac_address": mac_address,
                "location_id": location_id,
                "location_name": location_name or "Non assigné",
                "assigned_at": assigned_local.strftime("%d/%m/%Y %H:%M:%S") if assigned_local else "—",
                "latest_measurement": latest_local.strftime("%d/%m/%Y %H:%M") if latest_local else "Aucune mesure",
                "history": histories.get(sensor_id, []),
            }
        )

    return {
        "sensors": sensors,
        "locations": [{"id": row[0], "name": row[1]} for row in location_rows],
    }

async def assignments_page(request: web.Request) -> web.Response:
    template = request.app["templates"].get_template("assignments.html")
    try:
        data = await _load_assignments_data(request.app)
        status = 200
        error = None
    except Exception:
        logger.exception("[UI] Assignment page data query failed.")
        data = {"sensors": [], "locations": []}
        error = request.app["db_error"] or "Impossible de charger les affectations."
        status = 503

    messages = {
        "updated": ("success", "Affectation enregistrée à la date et à l'heure choisies."),
        "empty": ("error", "Indique le nom d'un emplacement."),
        "invalid": ("error", "Le nom doit contenir au maximum 80 caractères et aucun caractère de contrôle."),
        "missing-date": ("error", "Indique une date et une heure d'effet."),
        "invalid-date": ("error", "La date ou l'heure indiquée est invalide."),
        "nonexistent-date": ("error", "Cette heure locale n'existe pas à cause du passage à l'heure d'été."),
        "ambiguous-date": ("error", "Cette heure locale existe deux fois à cause du passage à l'heure d'hiver. Choisis une autre heure."),
        "not-configured": ("warning", request.app["assignment_db_error"] or "Le compte PostgreSQL de gestion n'est pas configuré."),
        "occupied": ("error", "Cet emplacement est déjà occupé à cet instant, ou une affectation se chevauche."),
        "unknown-sensor": ("error", "Ce capteur n'existe plus dans la base de données."),
        "database": ("error", "Impossible d'enregistrer l'affectation. Consulte les logs du collecteur."),
    }
    notice = messages.get(request.query.get("status") or request.query.get("error"))
    html = await template.render_async(
        username=UI_USERNAME,
        csrf_token=request["session"]["csrf_token"],
        config_timezone=LOCAL_TZ_NAME,
        data=data,
        error=error,
        notice=notice,
        assignment_enabled=request.app["assignment_db_pool"] is not None,
        request_assignment_error=request.app["assignment_db_error"],
        default_effective_at=(
            _local_time(
                datetime.now(timezone.utc).replace(second=0, microsecond=0)
                + timedelta(minutes=1)
            ).strftime("%Y-%m-%dT%H:%M")
        ),
    )
    return web.Response(text=html, content_type="text/html", status=status)

async def save_assignment(request: web.Request) -> web.StreamResponse:
    try:
        form = await request.post()
    except (ValueError, web.HTTPRequestEntityTooLarge):
        raise web.HTTPBadRequest(text="Invalid assignment request.")

    supplied_token = str(form.get("csrf_token", ""))
    expected_token = request["session"]["csrf_token"]
    if not secrets.compare_digest(supplied_token, expected_token):
        raise web.HTTPForbidden(text="CSRF validation failed.")

    try:
        sensor_id = int(request.match_info["sensor_id"])
    except (KeyError, ValueError):
        raise web.HTTPBadRequest(text="Invalid sensor ID.")
    if sensor_id <= 0:
        raise web.HTTPBadRequest(text="Invalid sensor ID.")

    location_name = str(form.get("location_name", "")).strip()
    if not location_name:
        raise web.HTTPFound(location="/assignments?error=empty")
    if len(location_name) > 80 or any(ord(char) < 32 or ord(char) == 127 for char in location_name):
        raise web.HTTPFound(location="/assignments?error=invalid")

    try:
        effective_at = _parse_local_datetime(str(form.get("effective_at", "")))
    except ValueError as exc:
        error_code = str(exc)
        if error_code not in {"missing-date", "invalid-date", "nonexistent-date", "ambiguous-date"}:
            error_code = "invalid-date"
        raise web.HTTPFound(location=f"/assignments?error={error_code}")

    await _ensure_assignment_pool(request.app)
    pool = request.app["assignment_db_pool"]
    if pool is None:
        raise web.HTTPFound(location="/assignments?error=not-configured")

    try:
        await persist_sensor_location(
            pool,
            sensor_id,
            location_name,
            effective_at,
            changed_by=UI_USERNAME,
        )
        registry = request.app.get("sensor_registry")
        if registry is not None:
            registry.schedule_mapping_refresh(effective_at)
        logger.info(
            "[UI] User %s assigned sensor %s to %r from %s.",
            UI_USERNAME,
            sensor_id,
            location_name,
            effective_at.isoformat(),
        )
        raise web.HTTPFound(location="/assignments?status=updated")
    except web.HTTPException:
        raise
    except ValueError:
        raise web.HTTPFound(location="/assignments?error=unknown-sensor")
    except Exception as exc:
        sqlstate = getattr(exc, "sqlstate", None)
        if sqlstate == "23P01":
            logger.warning("[UI] Assignment rejected by exclusion constraint: %s", exc)
            raise web.HTTPFound(location="/assignments?error=occupied")
        logger.exception("[UI] Failed to save sensor assignment.")
        raise web.HTTPFound(location="/assignments?error=database")

async def dashboard(request: web.Request) -> web.Response:
    template = request.app["templates"].get_template("dashboard.html")
    try:
        data = await _load_dashboard_data(request.app)
        status = 200
        error = None
    except Exception:
        logger.exception("[UI] Dashboard data query failed.")
        data = {
            "summary": None,
            "sensors": [],
        }
        error = request.app["db_error"] or "Impossible de charger les données du tableau de bord."
        status = 503

    html = await template.render_async(
        username=UI_USERNAME,
        csrf_token=request["session"]["csrf_token"],
        config_timezone=LOCAL_TZ_NAME,
        data=data,
        error=error,
    )
    return web.Response(text=html, content_type="text/html", status=status)

async def on_startup(app: web.Application) -> None:
    await _ensure_readonly_pool(app)
    await _ensure_assignment_pool(app)

async def on_cleanup(app: web.Application) -> None:
    for pool_key, label in (("assignment_db_pool", "assignment"), ("db_pool", "read-only")):
        pool = app.get(pool_key)
        if pool is not None and not pool.closed:
            await pool.close()
            logger.info("[UI] PostgreSQL %s pool closed.", label)

def create_app(sensor_registry=None) -> web.Application:
    """Build the authenticated Web interface for monitoring and assignments."""
    app = web.Application(
        client_max_size=16 * 1024,
        middlewares=[security_headers_middleware, authentication_middleware],
    )
    app["templates"] = _template_environment()
    app["sessions"] = {}
    app["login_csrf"] = {}
    app["login_attempts"] = {}
    app["db_pool"] = None
    app["db_error"] = None
    app["db_lock"] = asyncio.Lock()
    app["assignment_db_pool"] = None
    app["assignment_db_error"] = None
    app["assignment_db_lock"] = asyncio.Lock()
    app["sensor_registry"] = sensor_registry

    app.router.add_get("/healthz", healthz, name="health")
    app.router.add_get("/login", login_page, name="login")
    app.router.add_post("/login", login_submit, name="login-submit")
    app.router.add_get("/", dashboard, name="dashboard")
    app.router.add_get("/assignments", assignments_page, name="assignments")
    app.router.add_post(r"/assignments/{sensor_id:\d+}", save_assignment, name="save-assignment")
    app.router.add_post("/logout", logout, name="logout")
    app.router.add_static("/static/", STATIC_DIR, show_index=False)

    app.on_startup.append(on_startup)
    app.on_cleanup.append(on_cleanup)
    return app

async def _run_server(stop_event: asyncio.Event, port: int, sensor_registry=None) -> None:
    runner = web.AppRunner(create_app(sensor_registry=sensor_registry))
    try:
        await runner.setup()
        site = web.TCPSite(runner, host=UI_HOST, port=port)
        await site.start()
        logger.info("[UI] Dashboard listening on http://%s:%s/", UI_HOST, port)
        await stop_event.wait()
    finally:
        await runner.cleanup()
        logger.info("[UI] Web interface stopped.")

async def supervise_interface(stop_event: asyncio.Event, port: int = UI_PORT, sensor_registry=None) -> None:
    """Supervise the optional Web interface without taking down BLE collection."""
    while not stop_event.is_set():
        try:
            await _run_server(stop_event, port, sensor_registry=sensor_registry)
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("[UI] Web interface failed; retrying in %s seconds.", RESTART_DELAY_SECONDS)

        if stop_event.is_set():
            break

        try:
            await asyncio.wait_for(stop_event.wait(), timeout=RESTART_DELAY_SECONDS)
        except asyncio.TimeoutError:
            continue
