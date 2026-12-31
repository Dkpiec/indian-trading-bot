"""FastAPI application factory — Indian Trading Bot control plane."""

from __future__ import annotations

import asyncio
import time
from contextlib import asynccontextmanager
from datetime import datetime, timezone

import structlog
from fastapi import FastAPI, HTTPException, Request
from fastapi.middleware.cors import CORSMiddleware
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from core.config import settings
from core.security import MasterCredentialRouter, set_insecure_default_jwt_secret

log = structlog.get_logger(__name__)


def _install_log_buffer(app, maxlen: int = 2000) -> None:
    """Install a bounded in-memory ring buffer of structlog records.

    GET /api/v1/logs reads app.state.log_buffer. Coolify's logs API only
    returns the container entrypoint tail (~113 lines) for this app, so
    without this buffer an operator cannot see supervisor ticks, WS
    reconnects or broker errors at all. Records are stored as one-line
    strings, newest last, capped at ``maxlen``.
    """
    from collections import deque

    buf: deque = deque(maxlen=maxlen)
    app.state.log_buffer = buf

    def _capture(logger, method_name, event_dict):
        try:
            parts = [f"[{method_name}] {event_dict.get('event', '')}"]
            for key, value in event_dict.items():
                if key == "event":
                    continue
                parts.append(f"{key}={value}")
            buf.append(" ".join(parts))
        except Exception:  # never let logging break trading
            pass
        return event_dict

    try:
        structlog.configure(
            processors=[
                _capture,
                structlog.processors.add_log_level,
                structlog.processors.TimeStamper(fmt="%H:%M:%S"),
                structlog.dev.ConsoleRenderer(),
            ]
        )
    except Exception as e:  # pragma: no cover - defensive
        app.state.log_buffer = None
        log.warning("log buffer install failed", error=str(e)[:200])


def _run_alembic_upgrade(cfg) -> None:
    """Run alembic upgrade in a sync context (called from thread pool)."""
    from alembic import command

    command.upgrade(cfg, "head")


# ---------------------------------------------------------------------------
# Database + Redis setup
# ---------------------------------------------------------------------------

engine = None
async_session_factory = None
_db_available = False
_db_init_attempted = False


async def _init_database_async() -> None:
    """Initialize the async database engine. Must be called from async context.

    If the target database doesn't exist yet, connects to the 'postgres'
    maintenance database and creates it first.
    """
    global engine, async_session_factory, _db_available, _db_init_attempted
    if _db_init_attempted and _db_available:
        return

    _db_init_attempted = True
    try:
        db_url = settings.database_url
        db_name = db_url.rstrip("/").split("/")[-1]

        from sqlalchemy import text

        # Test connection to target DB; if it doesn't exist, create it
        test_engine = create_async_engine(db_url, pool_size=1, echo=False)
        try:
            async with test_engine.connect() as conn:
                await conn.execute(text("SELECT 1"))
            log.info("Database connection OK", db=db_name)
        except Exception:
            # Database doesn't exist — create it via 'postgres' DB
            admin_url = db_url.replace(f"/{db_name}", "/postgres")
            admin_engine = create_async_engine(admin_url, pool_size=1, echo=False)
            try:
                async with admin_engine.connect() as admin_conn:
                    await admin_conn.execute(text(f'CREATE DATABASE "{db_name}"'))
                    await admin_conn.commit()
                    log.info("Created database", db=db_name)
            finally:
                await admin_engine.dispose()
        finally:
            await test_engine.dispose()

        # Now create the main engine (DB should exist)
        engine = create_async_engine(
            db_url,
            pool_size=10,
            max_overflow=20,
            pool_pre_ping=True,
            echo=False,
        )
        async_session_factory = async_sessionmaker(
            engine, class_=AsyncSession, expire_on_commit=False
        )
        _db_available = True
        log.info("Database engine initialized", url=db_url.split("@")[-1])
    except Exception as e:
        log.warning("Database engine init failed — running in degraded mode", error=str(e))
        _db_available = False


# Database init is deferred to lifespan (async-safe)
# _db_available is set to True after _init_database_async() succeeds in lifespan

_redis_pool = None


async def get_redis():
    """Lazy Redis connection pool. Returns None if Redis is unavailable."""
    global _redis_pool
    if _redis_pool is None:
        try:
            import redis.asyncio as aioredis

            _redis_pool = aioredis.from_url(
                settings.redis_url, encoding="utf-8", decode_responses=True
            )
        except Exception as e:
            log.warning("Redis pool init failed — running without Redis", error=str(e))
            _redis_pool = False  # sentinel: tried and failed
    return _redis_pool if _redis_pool else None


# ---------------------------------------------------------------------------
# Credential router (singleton) — initialized in lifespan after DB is ready
# ---------------------------------------------------------------------------

cred_router = None
# Will be set in lifespan() after _init_database_async() succeeds


# ---------------------------------------------------------------------------
# Strategy catalog seeding (audit fix #8: extracted from lifespan, uses
# bound parameters instead of inline literals)
# ---------------------------------------------------------------------------


_STALE_CATALOG_IDS = (
    "nifty-orb-v1", "banknifty-momentum-v1", "nifty-mean-revert-v1",
    "dhan_v6e_nifty", "dhan_v6e_nifty_pe", "nifty_slhunt_reversal",
    "orb_banknifty_fyers", "orb_banknifty_fyers_pe", "orb_sensex_dhan",
    "orb_sensex_dhan_pe", "sensex_slhunt_ce", "sensex_slhunt_pe",
)

_SEED_ROWS = (
    ("NIFTY101", "NIFTY ORB v6e", "NIFTY ORB v6e CE+PE legs", "dhan_v6e_nifty.py", "NIFTY", "NSE_FNO", "orb", '{"legs":["CE","PE"]}', "6e"),
    ("NIFTY102", "NIFTY SL-Hunt v4.1b", "NIFTY SL-Hunt v4.1b CE leg", "nifty_slhunt_reversal.py", "NIFTY", "NSE_FNO", "slhunt", '{"legs":["CE"]}', "4.1b"),
    ("BANKNIFTY101", "BankNifty ORB v2", "BankNifty ORB Invalidation v2 CE+PE monthly", "orb_banknifty_fyers.py", "BANKNIFTY", "NSE_FNO", "orb", '{"legs":["CE","PE"]}', "2"),
    ("SENSEX101", "SENSEX ORB Invalidation", "SENSEX ORB Invalidation CE+PE legs", "orb_sensex_dhan.py", "SENSEX", "BSE_FNO", "orb", '{"legs":["CE","PE"]}', "5"),
    ("SENSEX102", "SENSEX SL-Hunt V4.1g", "SENSEX SL-Hunt V4.1g CE legs", "sensex_slhunt_ce.py", "SENSEX", "BSE_FNO", "slhunt", '{"legs":["CE"]}', "4.1g"),
)


async def _seed_strategy_catalog(session_factory) -> None:
    """Seed the strategy catalog if empty; fix stale SENSEX segments.

    Audit fix #8: extracted from lifespan and fully parameterized — every
    value is bound, so no string interpolation ever reaches the SQL layer.
    """
    from sqlalchemy import text

    try:
        async with session_factory() as session:
            # Clear stale sample/old strategies that don't match live roster
            await session.execute(
                text("DELETE FROM strategy_catalog WHERE id = ANY(:ids)"),
                {"ids": list(_STALE_CATALOG_IDS)},
            )
            await session.commit()

            result = await session.execute(
                text("SELECT COUNT(*) FROM strategy_catalog")
            )
            count = result.scalar() or 0
            if count == 0:
                insert_sql = text(
                    "INSERT INTO strategy_catalog "
                    "(id, display_name, description, plugin_file, underlying, "
                    "segment, strategy_type, default_params, is_active, version, "
                    "created_at, updated_at) VALUES "
                    "(:id, :display_name, :description, :plugin_file, :underlying, "
                    ":segment, :strategy_type, CAST(:default_params AS jsonb), "
                    "true, :version, NOW(), NOW()) ON CONFLICT (id) DO NOTHING"
                )
                for row in _SEED_ROWS:
                    await session.execute(
                        insert_sql,
                        {
                            "id": row[0],
                            "display_name": row[1],
                            "description": row[2],
                            "plugin_file": row[3],
                            "underlying": row[4],
                            "segment": row[5],
                            "strategy_type": row[6],
                            "default_params": row[7],
                            "version": row[8],
                        },
                    )
                log.info(
                    "Seeded %d merged strategies (CE+PE legs)", len(_SEED_ROWS)
                )
            else:
                log.info("Strategy catalog already has %d entries, skipping seed", count)

            # Fix the SENSEX segment in-place on every startup (parameterized).
            await session.execute(
                text(
                    "UPDATE strategy_catalog SET segment = :seg_new "
                    "WHERE underlying = :underlying AND segment = :seg_old"
                ),
                {"seg_new": "BSE_FNO", "underlying": "SENSEX", "seg_old": "NSE_FNO"},
            )
            await session.commit()
    except Exception as e:
        log.warning("Strategy catalog seed skipped", error=str(e))


# ---------------------------------------------------------------------------
# Lifespan
# ---------------------------------------------------------------------------


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Startup/shutdown hooks."""
    _install_log_buffer(app)
    log.info("Indian Trading Bot starting", version="4.0.0")

    # Refuse to serve admin APIs with the default JWT secret: anyone who
    # knows "change-me-in-production" (it ships in the repo) can forge
    # master tokens. The bot still runs its execution loop; auth-protected
    # endpoints 401/403 until JWT_SECRET is set via env.
    # audit fix #5: fail-fast production checks (encryption key, credential file perms)
    from core.security import check_production_security
    check_production_security()

    if settings.jwt_secret == "change-me-in-production":
        log.warning(
            "JWT_SECRET is the insecure default — master admin endpoints are "
            "disabled until JWT_SECRET is set via env"
        )
        set_insecure_default_jwt_secret(True)
    else:
        set_insecure_default_jwt_secret(False)

    # Initialize database (async-safe)
    global cred_router
    await _init_database_async()

    # Initialize credential router now that DB is available
    if _db_available and async_session_factory is not None:
        cred_router = MasterCredentialRouter(async_session_factory)
        log.info("Credential router initialized")
    else:
        log.warning("Credential router disabled — database unavailable")

    # Run Alembic migrations on startup (async-safe: no asyncio.run())
    global engine
    if _db_available and engine is not None:
        try:
            from sqlalchemy import text

            async with engine.begin() as conn:
                # Check if tables already exist (idempotent first-run check)
                result = await conn.execute(
                    text(
                        "SELECT COUNT(*) FROM information_schema.tables WHERE table_name = 'users'"
                    )
                )
                table_exists = result.scalar() == 1

                if not table_exists:
                    # Run the initial migration directly (avoids alembic CLI's asyncio.run)
                    from alembic.config import Config
                    import asyncio as _asyncio

                    alembic_cfg = Config("alembic.ini")
                    alembic_cfg.set_main_option("sqlalchemy.url", settings.database_url)

                    # alembic command.upgrade is sync; run in a thread to avoid
                    # blocking the event loop and avoid nested asyncio.run()
                    import concurrent.futures

                    with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
                        loop = _asyncio.get_event_loop()
                        await loop.run_in_executor(pool, lambda: _run_alembic_upgrade(alembic_cfg))
                    log.info("Database migrations applied")
                else:
                    log.info("Tables already exist, skipping migration")
        except Exception as e:
            log.warning("Alembic migration failed — attempting direct table creation", error=str(e))
            try:
                from layers.state.models import Base as _StateBase

                async with engine.begin() as _conn:
                    await _conn.run_sync(_StateBase.metadata.create_all)
                log.info("Tables created directly via SQLAlchemy metadata.create_all")
            except Exception as e2:
                log.warning("Direct table creation also failed", error=str(e2))
    else:
        log.info("Database unavailable — skipping migrations (degraded mode)")

    # ------------------------------------------------------------------
    # Seed strategy catalog if empty (only when DB is available)
    # audit fix #8: seed data moved out of lifespan into a dedicated
    # function; SQL uses bound parameters instead of inline literals.
    # ------------------------------------------------------------------
    if _db_available:
        await _seed_strategy_catalog(async_session_factory)
    else:
        log.info("Database unavailable — skipping strategy catalog seed (degraded mode)")

    # ------------------------------------------------------------------
    # Broker clients (real credentials from env / coolify.env)
    # ------------------------------------------------------------------
    from layers.brokers.upstox_client import UpstoxClient
    from layers.brokers.dhan_client import DhanClient

    upstox_client = None
    dhan_client = None

    if settings.upstox_access_token:
        upstox_client = UpstoxClient(access_token=settings.upstox_access_token)
        log.info("Upstox REST client initialized")
    else:
        log.warning("UPSTOX_ACCESS_TOKEN not set — Upstox REST disabled")

    # Resolve Dhan credentials with the same disk-first logic as the live
    # V0 engine (brokers.get_broker_credential): a daily-rotated token in a
    # coolify.env file must be picked up live, not only from the env that was
    # baked in at container build. Fall back to Settings / os.environ.
    def _disk_credential(key: str, settings_val: str) -> str:
        if settings_val:
            return settings_val
        import os

        for path in (
            "/app/coolify.env",
            "/opt/data/trading-engine/coolify.env",
            "/opt/data/secrets/coolify.env",
        ):
            if not os.path.exists(path):
                continue
            try:
                with open(path) as fh:
                    for line in fh:
                        line = line.strip()
                        if not line or line.startswith("#") or "=" not in line:
                            continue
                        k, v = line.split("=", 1)
                        if k.strip() == key:
                            v = v.strip()
                            if len(v) >= 2 and v[0] == v[-1] and v[0] in ("'", '"'):
                                v = v[1:-1]
                            if v:
                                return v
            except Exception:
                continue
        return os.environ.get(key, "")

    dhan_token = _disk_credential("DHAN_ACCESS_TOKEN", settings.dhan_access_token)
    dhan_client_id = _disk_credential("DHAN_CLIENT_ID", settings.dhan_client_id)

    if dhan_token and dhan_client_id:
        # audit fix: DhanClient init must never silently die — a swallowed
        # exception here left BotManager._app_state_dhan_client None for the
        # whole process lifetime, breaking /balance, /profit and /trades
        # with no error in the logs. Log the failure and keep dhan_client None
        # (degraded mode) so operators can see exactly why.
        try:
            dhan_client = DhanClient(client_id=dhan_client_id, access_token=dhan_token)
            log.info(
                "Dhan REST client initialized",
                source="settings"
                if (settings.dhan_access_token and settings.dhan_client_id)
                else "disk/env",
            )
        except Exception as e:
            dhan_client = None
            log.error(
                "DhanClient initialization FAILED — bot broker commands (/balance, /profit, /trades) will be unavailable",
                error=str(e),
                error_type=type(e).__name__,
            )
    else:
        log.warning(
            "DHAN credentials incomplete — Dhan REST disabled",
            token_set=bool(dhan_token),
            client_id_set=bool(dhan_client_id),
        )

    app.state.upstox_client = upstox_client
    app.state.dhan_client = dhan_client
    # In-container Dhan token self-mint: a daemon thread validates the env
    # token every 10 minutes and, when it is dead, mints a fresh 24h token
    # via TOTP+PIN (DHAN_PIN + DHAN_RENEW_TOKEN env) and swaps it live into
    # os.environ + the DhanClient. This is the durable fix for the stale
    # env-token DH-901 problem: the container cannot see host token files,
    # so it must be able to renew its own token.
    try:
        from layers.brokers.token_self_mint import start_background_renewal
        start_background_renewal(app.state, interval_s=600)
        log.info("Dhan token self-mint background loop started (interval 600s)")
    except Exception as e:
        log.error("token self-mint loop failed to start", error=str(e))
    app.state.async_session_factory = async_session_factory
    app.state.db_available = _db_available
    # Expose the DB engine on app.state so /health can read live values
    # (module-level globals are captured at import time, before lifespan
    # runs, and stay stale).
    app.state.db_engine = engine

    # ------------------------------------------------------------------
    # Upstox v3 WebSocket streamer (async wrapper)
    # ------------------------------------------------------------------
    from layers.brokers.upstox_ws_v3 import UpstoxWSV3

    upstox_ws = None
    ws_token = settings.upstox_analytics_token or settings.upstox_access_token
    if ws_token:
        upstox_ws = UpstoxWSV3(
            access_token=settings.upstox_access_token,
            analytics_token=settings.upstox_analytics_token,
        )
        # Don't start streaming yet — ExecutionEngine.start() connects the
        # feed and subscribes the armed instruments. The analytics token is
        # valid for 1 year, so no refresh logic is needed.
        token_kind = "analytics(1y)" if settings.upstox_analytics_token else "access(short)"
        log.info("Upstox v3 WS adapter ready (not yet connected)", token_type=token_kind)
    else:
        log.warning("No Upstox token available — v3 WS disabled; LTP will run on Dhan poll only")
    app.state.upstox_ws = upstox_ws

    # ------------------------------------------------------------------
    # Telegram bot (user's trading bot token)
    # ------------------------------------------------------------------
    from layers.telegram.bot_manager import BotManager

    redis = await get_redis()
    app.state.redis = redis
    bot_manager = BotManager(
        session_factory=async_session_factory,
        redis=redis,
        dhan_client=dhan_client,
    )
    app.state.bot_manager = bot_manager

    tg_token = settings.trading_telegram_bot_token
    tg_chat = settings.telegram_chat_id
    # Two apps (V0 engine + ITB app) share this token in production. Only ONE may
    # run the interactive Telegram command poller, or they fight over the bot's
    # update stream with HTTP 409 and commands silently stop being answered.
    # The V0 engine owns the interactive bot; ITB disables its poller unless
    # explicitly opted in with TRADING_BOT_POLLING=1 (ITB still serves /api/v1/*).
    import os as _os

    poll_enabled = _os.environ.get("TRADING_BOT_POLLING", "0") == "1"
    if tg_token and tg_chat and poll_enabled:
        try:
            await bot_manager.start_bot(
                user_id="system",
                token=tg_token,
                chat_id=tg_chat,
            )
            log.info("Telegram trading bot started", chat_id=tg_chat)
        except Exception as e:
            log.error("Telegram bot start failed", error=str(e))
    elif tg_token and tg_chat:
        log.info(
            "TRADING_BOT_POLLING unset — interactive bot poller disabled "
            "(V0 engine owns this token's update stream). REST /api/v1/* still live."
        )
        # Register the command menu (one-shot, no poller — no 409 conflict)
        try:
            import urllib.request as _ur, json as _json
            from layers.telegram.bot_manager import MENU_COMMANDS

            _cmds = [{"command": c.command, "description": c.description} for c in MENU_COMMANDS]
            _data = _json.dumps({"commands": _cmds}).encode()
            _req = _ur.Request(
                f"https://api.telegram.org/bot{tg_token}/setMyCommands",
                data=_data,
                headers={"Content-Type": "application/json"},
            )
            with _ur.urlopen(_req, timeout=10) as _r:
                _ok = _r.status == 200
            log.info("setMyCommands registered %d commands", len(_cmds), ok=_ok)
        except Exception as e:
            log.warning("setMyCommands failed: %s", str(e)[:200])
    else:
        log.warning("TRADING_TELEGRAM_BOT_TOKEN or TELEGRAM_CHAT_ID not set — bot disabled")

    # ------------------------------------------------------------------
    # Strategy execution engine + supervisor loop
    # ------------------------------------------------------------------
    from layers.strategies.engine import ExecutionEngine

    # audit fix #4: rename the execution engine so it no longer shadows the
    # module-level SQLAlchemy `engine`. The old code assigned ExecutionEngine
    # to `engine`, so the shutdown call `engine.dispose()` hit the
    # ExecutionEngine (no such method) instead of closing the SQLAlchemy
    # async engine's connection pool.
    execution_engine = ExecutionEngine(
        session_factory=async_session_factory,
        dhan_client=dhan_client,
        upstox_ws=upstox_ws,
        balance_floor_pct=settings.balance_floor_pct,
    )
    app.state.execution_engine = execution_engine
    await execution_engine.start()

    app.state.supervisor_task = asyncio.create_task(_supervisor_loop(execution_engine))
    log.info("Strategy supervisor started", engine_source=execution_engine._feed.source)

    yield

    # Shutdown
    app.state.supervisor_task.cancel()
    try:
        await app.state.supervisor_task
    except asyncio.CancelledError:
        pass

    # Stop execution engine
    if hasattr(app.state, "execution_engine"):
        try:
            await app.state.execution_engine.stop()
        except Exception as e:
            log.warning("Execution engine shutdown error", error=str(e))

    # Stop Telegram bot
    if bot_manager:
        try:
            await bot_manager.stop_all()
        except Exception as e:
            log.warning("Bot manager shutdown error", error=str(e))

    # Stop Upstox WS
    if upstox_ws:
        try:
            await upstox_ws.stop()
        except Exception as e:
            log.warning("Upstox WS shutdown error", error=str(e))

    # Close broker HTTP clients
    if upstox_client:
        await upstox_client.close()
    if dhan_client:
        await dhan_client.close()

    if _redis_pool and _redis_pool is not False:
        await _redis_pool.close()
    # Dispose the SQLAlchemy engine (module-level `engine`, no longer
    # shadowed) so all pooled DB connections close cleanly on shutdown.
    if engine:
        await engine.dispose()
    log.info("Indian Trading Bot stopped")


# ---------------------------------------------------------------------------
# App factory
# ---------------------------------------------------------------------------


def create_app() -> FastAPI:
    app = FastAPI(
        title="Indian Trading Bot",
        description="Multi-tenant Indian options trading platform with shared balance pool",
        version="4.0.0",
        lifespan=lifespan,
    )

    # CORS: never combine allow_credentials=True with allow_origins=["*"].
    # Browsers reject it per spec, and it leaks credentials to any origin.
    # Use an explicit allowlist; fall back to a safe default for local dev.
    import os as _cors_os

    _raw_origins = _cors_os.environ.get("CORS_ALLOWED_ORIGINS", "")
    _trusted_origins = [
        o.strip()
        for o in _raw_origins.split(",")
        if o.strip()
    ] or ["http://localhost:3000", "http://127.0.0.1:3000"]

    app.add_middleware(
        CORSMiddleware,
        allow_origins=_trusted_origins,
        allow_credentials=True,
        allow_methods=["GET", "POST", "PUT", "DELETE", "OPTIONS"],
        allow_headers=["Authorization", "Content-Type", "X-Requested-With"],
    )

    # Health endpoint
    @app.get("/health")
    async def health(request: Request):
        # Read live state from app.state (set by lifespan after DB init),
        # NOT module-level globals — those are captured at import time
        # (before lifespan runs) and stay False/None even after DB comes up.
        from sqlalchemy import text

        db_status = "unavailable"
        eng = getattr(request.app.state, "db_engine", None)
        if eng:
            try:
                async with eng.connect() as conn:
                    await conn.execute(text("SELECT 1"))
                db_status = "connected"
            except Exception:
                db_status = "unavailable"

        redis_status = "unavailable"
        redis_p = getattr(request.app.state, "redis", None)
        if redis_p and redis_p is not False:
            try:
                await redis_p.ping()
                redis_status = "connected"
            except Exception:
                redis_status = "unavailable"

        return {
            "status": "ok",
            "version": "4.0.0",
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "database": db_status,
            "redis": redis_status,
        }

    # Status endpoint (was missing)
    @app.get("/api/v1/status")
    async def get_status(request: Request):
        """Get bot status: database, redis, broker clients, active strategies,
        and Upstox WS V3 feed liveness (the signal behind the Telegram
        'WS alive=' report)."""
        db_avail = getattr(request.app.state, "db_available", False)
        redis_p = getattr(request.app.state, "redis", None)
        status = {
            "database": "connected" if db_avail else "unavailable",
            "redis": "connected" if redis_p and redis_p is not False else "unavailable",
            "dhan_client": bool(app.state.dhan_client)
            if hasattr(app.state, "dhan_client")
            else False,
            "upstox_client": bool(app.state.upstox_client)
            if hasattr(app.state, "upstox_client")
            else False,
            "active_strategies": 0,
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }
        # Upstox WS V3 feed liveness — the real 'WS alive' signal.
        ws = getattr(app.state, "upstox_ws", None)
        if ws:
            status["upstox_ws"] = {
                "running": ws._running,
                "healthy": bool(getattr(ws, "healthy", lambda: False)()),
                "last_tick_age_s": round(time.time() - ws._last_tick_ts, 1)
                if ws._last_tick_ts
                else None,
                "subscribed_instruments": len(getattr(ws, "_keys", []) or []),
            }
        else:
            status["upstox_ws"] = {
                "running": False,
                "healthy": False,
                "reason": "no adapter (no token)",
            }
        # Count active strategy instances if DB available
        if db_avail:
            try:
                from sqlalchemy import select, func
                from layers.state.models import StrategyInstance

                async with async_session_factory() as session:
                    result = await session.execute(
                        select(func.count()).where(StrategyInstance.status == "RUNNING")
                    )
                    status["active_strategies"] = result.scalar() or 0
            except Exception:
                pass
        # audit fix #9: broker error counters from the execution engine so
        # operators can see failure rates without grepping logs.
        exec_eng = getattr(app.state, "execution_engine", None)
        if exec_eng and hasattr(exec_eng, "broker_errors"):
            status["broker_errors"] = dict(exec_eng.broker_errors)
        # audit fix #5: reflect degraded mode when session_factory was None
        # at engine start (DB unavailable at boot). The engine still runs
        # (market data, WS feed) but cannot evaluate or place orders.
        if exec_eng and getattr(exec_eng, "_degraded", False):
            status["engine_mode"] = "degraded"
            status["database"] = "unavailable"
        return status

    # Diagnostic: Upstox WS feed state (read-only). Shows both the adapter
    # flags and the MarketDataFeed reconnect flags so an operator can tell a
    # healthy socket from one parked in the Case-0 dead state.
    @app.get("/api/v1/debug/upstox-ws-state")
    async def upstox_ws_state(request: Request):
        ws = getattr(request.app.state, "upstox_ws", None)
        eng = getattr(request.app.state, "execution_engine", None)
        feed = getattr(eng, "_feed", None) if eng else None
        last_tick = getattr(ws, "_last_tick_ts", 0.0) if ws else 0.0
        return {
            "adapter_running": bool(getattr(ws, "_running", False)) if ws else None,
            "adapter_connected": bool(ws.connected) if ws else None,
            "adapter_healthy": bool(ws.healthy()) if ws and hasattr(ws, "healthy") else None,
            "adapter_in_cooldown": bool(ws.in_cooldown()) if ws and hasattr(ws, "in_cooldown") else None,
            "last_tick_age_s": round(time.time() - last_tick, 1) if last_tick else None,
            "feed_ws_running": bool(getattr(feed, "_ws_running", False)) if feed else None,
            "feed_subscribed": sorted(getattr(feed, "_ws_subscribed", []) or []) if feed else [],
        }

    # Diagnostic: which Dhan token sources are visible inside the container.
    # Reports token PREFIXES and file mtimes only — never full tokens.
    @app.get("/api/v1/debug/dhan-token-sources")
    async def dhan_token_sources():
        import os as _os, base64 as _b64, json as _json
        def _prefix_exp(tok):
            if not tok or "." not in tok:
                return {"prefix": tok[:12] if tok else None, "exp": 0}
            try:
                p = tok.split(".")[1]; p += "=" * (-len(p) % 4)
                claims = _json.loads(_b64.urlsafe_b64decode(p))
                return {"prefix": tok[:12], "exp": claims.get("exp", 0)}
            except Exception:
                return {"prefix": tok[:12], "exp": 0}
        sources = {}
        env_tok = _os.environ.get("DHAN_ACCESS_TOKEN", "").strip()
        if env_tok:
            sources["env"] = _prefix_exp(env_tok)
        # Which DHAN-prefixed env vars are set in-container (names only).
        sources["dhan_env_keys_present"] = sorted(
            k for k in _os.environ if "DHAN" in k.upper()
        )
        for pth in ("/app/coolify.env", "/opt/data/trading-engine/coolify.env", "/opt/data/secrets/coolify.env"):
            ex = _os.path.exists(pth)
            info = {"exists": ex}
            if ex:
                info["mtime"] = _os.path.getmtime(pth)
                try:
                    with open(pth) as fh:
                        for line in fh:
                            line = line.strip()
                            if line.startswith("DHAN_ACCESS_TOKEN="):
                                t = line.split("=", 1)[1].strip().strip('"').strip("'")
                                info.update(_prefix_exp(t))
                except Exception:
                    pass
            sources[pth] = info
        cli = getattr(app.state, "dhan_client", None)
        held = getattr(cli, "_access_token", "") if cli else ""
        return {"sources": sources, "client_held": _prefix_exp(held) if held else None}

    # Balance endpoint (was missing)
    @app.get("/api/v1/balance")
    async def get_balance():
        """Get balance from active broker client."""
        if not hasattr(app.state, "dhan_client") or not app.state.dhan_client:
            return {
                "status": "unavailable",
                "message": "No broker client initialized. Check DHAN_ACCESS_TOKEN env var.",
            }
        try:
            balance = await app.state.dhan_client.get_balance()
            return {
                "status": "ok",
                "total_equity": balance.total_equity,
                "free_balance": balance.free_balance,
                "used_margin": balance.used_margin,
                "timestamp": balance.timestamp,
            }
        except Exception as e:
            return {
                "status": "error",
                "message": str(e),
            }

    # Register routers
    from rpc.auth import router as auth_router
    from rpc.strategies import router as strategies_router
    from rpc.catalog import router as catalog_router
    from rpc.admin import router as admin_router
    from rpc.telegram_api import router as telegram_router

    app.include_router(auth_router, prefix="/api/v1/auth", tags=["auth"])
    app.include_router(strategies_router, prefix="/api/v1/strategies", tags=["strategies"])
    app.include_router(catalog_router, prefix="/api/v1/catalog", tags=["catalog"])
    app.include_router(admin_router, prefix="/api/v1/admin", tags=["admin"])
    app.include_router(telegram_router, prefix="/api/v1/telegram", tags=["telegram"])
    from rpc.positions import router as positions_router

    app.include_router(positions_router, prefix="/api/v1", tags=["positions"])

    return app


app = create_app()


# ---------------------------------------------------------------------------
# Strategy Supervisor Loop (runs all armed user strategies concurrently)
# ---------------------------------------------------------------------------


async def _supervisor_loop(engine=None):
    """Main loop: delegates to the execution engine every second.

    The engine handles:
      - querying armed subscriptions
      - fetching market data (Upstox WS / Dhan fallback)
      - calling evaluate_tick() on strategy plugins
      - placing Dhan orders
      - updating StrategyInstance / TradeOrderLedger rows
    """
    if engine is None:
        # Fallback: no engine (DB unavailable at startup)
        log.info("Supervisor loop running without engine (degraded)")
        while True:
            await asyncio.sleep(30.0)
            return

    log.info("Supervisor loop started", feed=engine._feed.source)
    consecutive_errors = 0
    last_error_log = 0.0
    while True:
        try:
            await asyncio.sleep(1.0)
            await engine.tick()
            consecutive_errors = 0  # Reset on success
        except asyncio.CancelledError:
            raise
        except Exception as e:
            consecutive_errors += 1
            now = time.time()
            # Log first error immediately, then throttle to every 60s
            if consecutive_errors == 1 or (now - last_error_log) > 60:
                log.error(
                    "Supervisor loop error",
                    error=str(e),
                    consecutive=consecutive_errors,
                )
                last_error_log = now
            await asyncio.sleep(min(5.0 * consecutive_errors, 60.0))
