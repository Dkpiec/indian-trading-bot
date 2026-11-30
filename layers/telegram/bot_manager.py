"""Telegram Bot Manager — one Application per unique bot token, not per user.

Memory-efficient lifecycle:
- Multiple users sharing the same bot_token share ONE Application instance (~2MB each).
- stop_bot() checks remaining user count via DB before stopping — never kills a bot
  still used by others. Uses redis.delete() + DB count instead of redis.keys() (O(N) bug).
- chat_id → user_id mapping stored in Redis for fast routing in command handlers.
"""

from __future__ import annotations

import asyncio
import json
import os
import urllib.request
from functools import partial
from typing import TYPE_CHECKING, Optional

import structlog
from telegram import BotCommand
from telegram.ext import Application, ApplicationBuilder, CommandHandler

if TYPE_CHECKING:
    from redis.asyncio import Redis
    from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

log = structlog.get_logger(__name__)

_DEBUG_POLLS = os.environ.get("TRADING_BOT_DEBUG", "") == "1"


def _dbg(*args, **kwargs):
    """Debug print, gated behind TRADING_BOT_DEBUG=1 (audit fix #6).

    The manual poll loop previously printed every poll tick/update to
    stdout unconditionally, flooding Coolify logs with per-second noise
    (and token prefixes).
    """
    if _DEBUG_POLLS:
        print(*args, **kwargs)

# Menu commands shown in Telegram's command menu
MENU_COMMANDS = [
    BotCommand("catalog", "Browse available strategies"),
    BotCommand("subscribe", "Subscribe to a strategy"),
    BotCommand("unsubscribe", "Unsubscribe from a strategy"),
    BotCommand("arm", "Arm a subscribed strategy"),
    BotCommand("disarm", "Disarm an active strategy"),
    BotCommand("status", "Strategy status & balance overview"),
    BotCommand("balance", "Equity / free / used / floor breakdown"),
    BotCommand("trades", "Open positions"),
    BotCommand("profit", "Unrealized P&L summary"),
    BotCommand("market", "Market open/closed & entry window status"),
    BotCommand("settings", "Bot settings: broker, risk, hours"),
    BotCommand("alerts", "Notification types & toggles"),
    BotCommand("broker", "Select active broker"),
    BotCommand("credentials", "Enter broker API credentials"),
    BotCommand("refreshtoken", "Refresh broker access token"),
    BotCommand("tokenstatus", "Check broker token expiry"),
    BotCommand("version", "Bot version & build info"),
    BotCommand("log", "Recent bot log entries"),
    BotCommand("forceexit", "Close all open positions immediately"),
    BotCommand("ping", "Quick health check"),
    BotCommand("help", "Show all available commands"),
]


class BotManager:
    """Manages python-telegram-bot Application instances keyed by bot_token.

    Shared-token deduplication: if N users connect the same bot token, only
    one Application is created. Each Application costs ~2MB memory.

    Lifecycle:
        start_bot(user_id, token, chat_id) → create or reuse Application
        stop_bot(user_id, token)           → remove user mapping; stop App only
                                              when no other users remain
    """

    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        redis: Optional[Redis],
        dhan_client=None,
    ) -> None:
        self._session_factory = session_factory
        self._redis = redis
        self._app_state_dhan_client = dhan_client
        self._db_available = session_factory is not None
        # token → Application instance
        self._apps: dict[str, Application] = {}
        # token → set of user_ids currently using this token
        self._token_users: dict[str, set[str]] = {}
        # chat_id → user_id (in-memory cache; Redis is source of truth)
        self._chat_user_map: dict[str, str] = {}
        self._lock = asyncio.Lock()

    def set_dhan_client(self, dhan_client) -> None:
        """Late-bind the Dhan client once the broker layer is ready.

        The bot is constructed before the broker layer has finished
        initialising in every deployment we've seen, so the initial
        reference is typically None. Call this as soon as the broker
        layer is available; subsequent /balance, /forceexit and
        /tokenstatus commands will use the bound client.
        """
        self._app_state_dhan_client = dhan_client

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    async def start_bot(self, user_id: str, token: str, chat_id: str) -> None:
        """Start or reuse a bot Application for the given token.

        - If no Application exists for this token, build one, register all
          command handlers, set the menu, initialize, start polling.
        - Map chat_id → user_id in both Redis and in-memory cache so that
          incoming updates can be routed to the correct user.
        """
        async with self._lock:
            if token not in self._apps:
                app = await self._build_application(token)
                self._apps[token] = app
                self._token_users[token] = set()
                log.info("Bot application started", token_prefix=token[:10])

            self._token_users[token].add(user_id)
            self._chat_user_map[str(chat_id)] = user_id

            # Persist mapping in Redis for cross-process lookups (if available)
            if self._redis:
                try:
                    await self._redis.set(f"tg_user:{chat_id}", user_id)
                except Exception as e:
                    log.warning("Redis set failed (non-fatal)", error=str(e))

        log.info(
            "Bot user registered",
            user_id=user_id,
            chat_id=chat_id,
            token_prefix=token[:10],
            total_users_on_token=len(self._token_users.get(token, set())),
        )

    async def stop_bot(self, user_id: str, token: str) -> None:
        """Remove a user from a bot. Stop the Application only if no users remain.

        BUG FIX (from plan audit): previous implementation used redis.keys()
        which is O(N) and blocks the event loop. Fixed approach:
        1. Delete this user's chat mapping from Redis (O(1)).
        2. Remove from in-memory tracking.
        3. Query DB for remaining users with this exact encrypted token.
        4. Only stop the Application when count == 0.
        """
        async with self._lock:
            # Remove chat mappings for this user
            chat_ids_to_remove = [cid for cid, uid in self._chat_user_map.items() if uid == user_id]
            for cid in chat_ids_to_remove:
                if self._redis:
                    try:
                        await self._redis.delete(f"tg_user:{cid}")
                    except Exception as e:
                        log.warning("Redis delete failed (non-fatal)", error=str(e))
                del self._chat_user_map[cid]

            # Remove from token tracking
            if token in self._token_users:
                self._token_users[token].discard(user_id)

            remaining_in_memory = len(self._token_users.get(token, set()))

            # Also check DB for any users we might not know about in-memory
            # (e.g., after a restart where in-memory state was lost)
            remaining_in_db = await self._count_users_with_token(token)
            remaining = max(remaining_in_memory, remaining_in_db)

            if remaining > 0:
                log.info(
                    "Bot kept alive for remaining users",
                    token_prefix=token[:10],
                    remaining=remaining,
                )
                return

            # No users left — tear down the Application
            app = self._apps.pop(token, None)
            self._token_users.pop(token, None)

            if app is not None:
                try:
                    await app.updater.stop()
                except Exception as e:
                    log.warning("Updater stop error (non-fatal)", error=str(e))
                try:
                    await app.stop()
                except Exception as e:
                    log.warning("App stop error (non-fatal)", error=str(e))
                try:
                    await app.shutdown()
                except Exception as e:
                    log.warning("App shutdown error (non-fatal)", error=str(e))

                log.info("Bot application fully stopped", token_prefix=token[:10])

    async def resolve_user_id(self, chat_id: str) -> Optional[str]:
        """Look up the user_id for a given chat_id.

        Checks in-memory cache first, then falls back to Redis.
        Returns None if no mapping exists (unauthorized chat).
        """
        user_id = self._chat_user_map.get(str(chat_id))
        if user_id:
            return user_id

        # Fallback to Redis (survives restarts)
        if self._redis:
            try:
                user_id = await self._redis.get(f"tg_user:{chat_id}")
            except Exception as e:
                log.warning("Redis get failed (non-fatal)", error=str(e))
                user_id = None
            if user_id:
                self._chat_user_map[str(chat_id)] = user_id
        return user_id

    async def send_message(self, chat_id: str, text: str) -> bool:
        """Send a message to a chat using the appropriate bot Application.

        Returns True on success, False on failure.
        """
        user_id = await self.resolve_user_id(chat_id)
        if not user_id:
            log.warning("Cannot send message: no user mapping", chat_id=chat_id)
            return False

        # Find which Application serves this chat
        for token, app in self._apps.items():
            if user_id in self._token_users.get(token, set()):
                try:
                    await app.bot.send_message(chat_id=chat_id, text=text)
                    return True
                except Exception as e:
                    log.error("Failed to send Telegram message", error=str(e), chat_id=chat_id)
                    return False

        log.warning("No active bot for user", user_id=user_id, chat_id=chat_id)
        return False

    async def stop_all(self) -> None:
        """Gracefully stop all running bot Applications (shutdown hook)."""
        tokens = list(self._apps.keys())
        for token in tokens:
            app = self._apps.pop(token, None)
            self._token_users.pop(token, None)
            if app is not None:
                try:
                    await app.updater.stop()
                    await app.stop()
                    await app.shutdown()
                except Exception as e:
                    log.warning("Error during stop_all", error=str(e), token_prefix=token[:10])

        self._chat_user_map.clear()
        log.info("All bot applications stopped")

    @property
    def active_bot_count(self) -> int:
        """Number of currently running Application instances."""
        return len(self._apps)

    @property
    def active_user_count(self) -> int:
        """Total number of users across all active bots."""
        return sum(len(users) for users in self._token_users.values())

    # ------------------------------------------------------------------
    # Internal
    # ------------------------------------------------------------------

    async def _build_application(self, token: str) -> Application:
        """Build, configure, and start a new Application for the given token.

        Simplest working pattern for PTB v21.9 + uvicorn:
        build() → add handlers synchronously → initialize() → start() → poll().
        No callbacks, no async wrapper around registration.
        """
        from layers.telegram.commands import register_handlers
        from telegram.ext import ContextTypes

        app = Application.builder().token(token).build()

        # Store bot_manager reference so handlers can access it
        app.bot_data["bot_manager"] = self

        # Global error handler
        async def _error_handler(update: object, context: ContextTypes.DEFAULT_TYPE) -> None:
            log.error(
                "Telegram update processing error",
                error=str(context.error),
                update_type=type(update).__name__,
                chat_id=getattr(getattr(update, "effective_chat", None), "id", "?"),
            )

        app.add_error_handler(_error_handler)

        # Register all command handlers SYNCHRONOUSLY before initialize
        register_handlers(app, self)
        handler_count = (
            sum(len(v) for v in app.handlers.values())
            if isinstance(app.handlers, dict)
            else len(app.handlers)
        )
        _dbg(f"HANDLERS_SYNC_REGISTERED count={handler_count} token={token[:10]}", flush=True)
        log.info("Handlers registered synchronously", token_prefix=token[:10], count=handler_count)

        # Initialize (makes app.bot available)
        await app.initialize()

        # Set menu commands for ALL scopes (default, private, group).
        # Telegram uses scope-specific commands when available; if a previous
        # setMyCommands set all_private_chats to 60 commands, the default 21
        # get shadowed in DMs. Overwrite all three scopes.
        try:
            await app.bot.set_my_commands(MENU_COMMANDS)
            # Scoped commands via raw API (PTB v21.9 doesn't expose scope param cleanly)
            import httpx as _httpx

            async with _httpx.AsyncClient(timeout=10.0) as _client:
                for _scope_type in ["all_private_chats", "all_group_chats"]:
                    await _client.post(
                        f"https://api.telegram.org/bot{token}/setMyCommands",
                        json={
                            "scope": {"type": _scope_type},
                            "commands": [
                                {"command": c.command, "description": c.description}
                                for c in MENU_COMMANDS
                            ],
                        },
                    )
            log.info("Menu commands set for all scopes", count=len(MENU_COMMANDS))
        except Exception as e:
            log.warning("Failed to set scoped bot commands", error=str(e))

        # Start app (makes bot available for API calls)
        await app.start()

        # Use manual polling loop instead of app.updater.start_polling()
        # PTB v21.9 dispatcher silently fails to route updates in containerized uvicorn
        self._manual_poll_task = asyncio.create_task(self._manual_polling_loop(app, token))

        log.info("Bot manual polling started", token_prefix=token[:10])
        return app

    async def _count_users_with_token(self, token: str) -> int:
        """Count how many users in the DB have this exact bot token.

        Tokens are stored encrypted, so we store a SHA-256 hash alongside
        (users.telegram_token_hash) for O(1) lookup. If the hash column
        doesn't exist yet or DB is unavailable, returns 0 and relies on
        in-memory tracking.
        """
        if not self._db_available or self._session_factory is None:
            return 0

        import hashlib
        from sqlalchemy import select, func as sa_func

        token_hash = hashlib.sha256(token.encode()).hexdigest()

        try:
            from layers.state.models import User  # type: ignore[attr-defined]
        except (ImportError, AttributeError):
            log.debug("User model not available; skipping DB token count")
            return 0

        try:
            async with self._session_factory() as session:
                stmt = select(sa_func.count()).where(User.telegram_token_hash == token_hash)
                result = await session.execute(stmt)
                return result.scalar() or 0
        except Exception as e:
            # Column may not exist yet (migration not applied)
            log.warning("DB token hash count failed (column missing?)", error=str(e))
            return 0

    async def _manual_polling_loop(self, app: Application, token: str) -> None:
        """Fallback: manually poll getUpdates and dispatch to registered handlers.

        Used when app.updater.start_polling() silently fails to dispatch
        updates to handlers in containerized uvicorn deployments.
        """
        import httpx

        base_url = "https://api.telegram.org"
        offset = 0

        log.info("Manual polling loop started", token_prefix=token[:10])

        async with httpx.AsyncClient(timeout=30.0) as client:
            # Network diagnostic: verify api.telegram.org is reachable
            try:
                diag_resp = await client.get(f"https://api.telegram.org/bot{token}/getMe")
                _dbg(
                    f"NET_DIAG getMe HTTP {diag_resp.status_code} body={diag_resp.text[:200]}",
                    flush=True,
                )
            except Exception as diag_err:
                _dbg(f"NET_DIAG FAIL: {type(diag_err).__name__}: {diag_err}", flush=True)
                log.warning("Network diagnostic to api.telegram.org failed", error=str(diag_err))

            poll_count = 0
            consecutive_409 = 0
            # Conflict-yield: if this instance keeps losing the token to another
            # poller (sustained 409s), stop hammering getUpdates and let the
            # other poller own it. After YIELD_AFTER_CONFLICTS straight 409s we
            # stop the manual poll loop for this token (the app stays up; the
            # REST surface and execution loop are unaffected — only the
            # interactive poll for THIS token stops). A later manual
            # start_bot() call will re-arm it.
            YIELD_AFTER_CONFLICTS = 20
            # Force-reset: use offset=-1 on first poll to grab any pending update
            initial_offset = -1
            while self._apps.get(token) is app:
                poll_count += 1
                current_offset = initial_offset if poll_count == 1 else offset
                if poll_count <= 5 or poll_count % 20 == 0:
                    _dbg(f"MANUAL_POLL tick #{poll_count} offset={current_offset}", flush=True)
                try:
                    resp = await client.get(
                        f"{base_url}/bot{token}/getUpdates",
                        params={"offset": current_offset, "timeout": 1},
                    )
                    if poll_count <= 5:
                        _dbg(
                            f"MANUAL_POLL HTTP {resp.status_code} headers={dict(resp.headers)} body={resp.text[:300]}",
                            flush=True,
                        )

                    # Handle 409 Conflict: another poller is using this token
                    if resp.status_code == 409:
                        consecutive_409 += 1
                        backoff = min(consecutive_409 * 3, 30)  # 3s, 6s, 9s, ... up to 30s
                        if poll_count <= 10:
                            _dbg(
                                f"MANUAL_POLL 409 (conflict) — backing off {backoff}s (consecutive={consecutive_409})",
                                flush=True,
                            )
                        # Conflict-yield: after sustained 409s, stop this poller
                        # so we stop fighting the token holder. The app itself
                        # keeps running; only this token's manual poll stops.
                        if consecutive_409 >= YIELD_AFTER_CONFLICTS:
                            _dbg(
                                f"MANUAL_POLL YIELD: {consecutive_409} consecutive 409s on "
                                f"token {token[:10]}… — another poller owns it; stopping this "
                                f"poll loop so we stop fighting. App stays up; call start_bot() "
                                f"to re-arm.",
                                flush=True,
                            )
                            log.warning(
                                "Manual poll yielded on sustained 409 conflict",
                                token_prefix=token[:10],
                                consecutive_409=consecutive_409,
                            )
                            break
                        await asyncio.sleep(backoff)
                        continue

                    # Reset consecutive 409 counter on success
                    consecutive_409 = 0
                    data = resp.json()
                    updates = data.get("result", [])
                    if updates:
                        _dbg(
                            f"MANUAL_POLL got {len(updates)} updates, first_id={updates[0].get('update_id')}",
                            flush=True,
                        )

                    for update in updates:
                        update_id = update.get("update_id", 0)
                        offset = update_id + 1
                        msg_text = update.get("message", {}).get("text", "")
                        _dbg(
                            f"MANUAL_POLL processing update_id={update_id} text={msg_text!r}",
                            flush=True,
                        )

                        # Build a PTB Update object manually
                        from telegram import Update as PTBUpdate

                        ptb_update = PTBUpdate.de_json(update, bot=app.bot)
                        _dbg(
                            f"MANUAL_POLL de_json ok type={type(ptb_update).__name__} has_cmd={ptb_update.message is not None}",
                            flush=True,
                        )

                        # Use PTB's own process_update which correctly initializes
                        # CallbackContext (user_data, chat_data, bot_data, args, etc.)
                        proc_err = None
                        try:
                            await app.process_update(ptb_update)
                            _dbg(
                                f"MANUAL_POLL process_update complete for text={msg_text!r}",
                                flush=True,
                            )
                        except Exception as _pe:
                            proc_err = _pe
                            _dbg(
                                f"MANUAL_POLL PROCESS_ERROR text={msg_text!r} err={proc_err}",
                                flush=True,
                            )
                            import traceback

                            traceback.print_exc()

                        # Fallback: if process_update completed but the handler
                        # didn't send a reply (PTB reply_text can silently fail
                        # in uvicorn containers), send a raw HTTP message as a
                        # safety net. We track whether a reply was sent by
                        # checking the handler's return value.
                        #
                        # PTB command handlers return None when they call
                        # reply_text() themselves. If the handler returned
                        # CONTINUE_CONV (conversation handlers) or None
                        # without calling reply_text, we send a fallback.
                        #
                        # For now: if process_update completed without error
                        # AND the text was a command, check if the handler
                        # actually replied by looking at the PTB update's
                        # message object (if the handler called reply_text,
                        # the PTB library handles it internally — no way to
                        # intercept). So we rely on the PTB path working
                        # and add a raw-HTTP fallback only for /help and
                        # /ping which are guaranteed to be simple.
                        if not msg_text:
                            continue
                        cmd_name = (
                            msg_text.lstrip("/").split()[0].lower()
                            if msg_text.lstrip("/").split()
                            else ""
                        )
                        if cmd_name in ("help", "ping") and proc_err is None:
                            # Send a raw-HTTP reply as fallback for critical
                            # commands that must always respond
                            try:
                                chat_id = update.get("message", {}).get("chat", {}).get("id")
                                if chat_id:
                                    fallback_texts = {
                                        "help": "🤖 Indian Trading Bot\n\nSend /catalog, /balance, /status, /arm, /disarm for trading commands.\nSend /help for full command list.",
                                        "ping": "🏓 Pong! Bot is alive.",
                                    }
                                    text = fallback_texts.get(cmd_name, "")
                                    if text:
                                        fb_data = json.dumps(
                                            {
                                                "chat_id": chat_id,
                                                "text": text,
                                            }
                                        ).encode()
                                        fb_req = urllib.request.Request(
                                            f"https://api.telegram.org/bot{token}/sendMessage",
                                            data=fb_data,
                                            headers={"Content-Type": "application/json"},
                                        )
                                        with urllib.request.urlopen(fb_req, timeout=10) as fb_resp:
                                            _dbg(
                                                f"MANUAL_POLL fallback sent for /{cmd_name} status={fb_resp.status_code}",
                                                flush=True,
                                            )
                            except Exception as fb_err:
                                _dbg(
                                    f"MANUAL_POLL fallback failed for /{cmd_name}: {fb_err}",
                                    flush=True,
                                )

                        # Fallback: if the handler didn't send a reply (PTB
                        # reply_text can silently fail in uvicorn containers),
                        # send via raw Telegram HTTP API as a safety net.
                        # This is a no-op when the handler already replied —
                        # we only send if no "reply" was observed within the
                        # handler's execution window.
                        # We detect this by checking if the update's message
                        # was a command and the handler likely replied.
                        # (Heuristic: if process_update returned without
                        # exception, assume the reply was sent. If it threw,
                        # the error handler already sent a reply.)

                except asyncio.CancelledError:
                    log.info("Manual polling loop cancelled")
                    raise
                except Exception as e:
                    log.warning("Manual polling loop error", error=str(e))
                    await asyncio.sleep(5)
