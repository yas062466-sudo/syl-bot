# syl server build — target guild 1526348383521083422
# Optimized for low latency, write-through caching, single-pass message handling.
# Powered by yas
import asyncio
import atexit
import datetime
import io
import json
import logging
import os
import random
import re
import sqlite3
import time
import typing
from collections import defaultdict, deque

import discord
from discord import app_commands
from discord.ext import commands, tasks

logger = logging.getLogger("syl")
logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO").upper(),
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
)

# ---------------------------------------------------------------------------
# Database & Write-Through Caching
# ---------------------------------------------------------------------------
DATA_DIR = os.getenv("DATA_DIR", "data")
os.makedirs(DATA_DIR, exist_ok=True)
DB_PATH = os.path.join(DATA_DIR, "esports.db")
db = sqlite3.connect(DB_PATH, timeout=30, check_same_thread=False)
db.execute("PRAGMA journal_mode=WAL")
db.execute("PRAGMA busy_timeout=30000")
db.execute("PRAGMA foreign_keys=ON")
db.execute("PRAGMA synchronous=NORMAL")
db.execute("PRAGMA temp_store=MEMORY")

_CONFIG_CACHE: dict[tuple[int, str], str] = {}
_TRUSTED_CACHE: dict[tuple[int, int], tuple[float, bool]] = {}
_FAQ_CACHE: dict[int, dict[str, str]] = {}
_AFK_CACHE: dict[tuple[int, int], str] = {}
_XP_BUFFER: dict[tuple[int, int], int] = {}
_XP_FLUSH_LOCK = asyncio.Lock()
_COMMAND_COUNT_CACHE: int | None = None


def _init_schema():
    db.executescript("""
        CREATE TABLE IF NOT EXISTS config(g INTEGER, k TEXT, v TEXT, PRIMARY KEY(g, k));
        CREATE TABLE IF NOT EXISTS xp(g INTEGER, u INTEGER, n INTEGER, PRIMARY KEY(g, u));
        CREATE TABLE IF NOT EXISTS roster(g INTEGER, u INTEGER, role TEXT, PRIMARY KEY(g, u));
        CREATE TABLE IF NOT EXISTS ticket_counters(g INTEGER, kind TEXT, n INTEGER NOT NULL, PRIMARY KEY(g, kind));
        CREATE TABLE IF NOT EXISTS trusted(g INTEGER, u INTEGER, PRIMARY KEY(g, u));
        CREATE TABLE IF NOT EXISTS allowed_bots(g INTEGER, bot_id INTEGER, PRIMARY KEY(g, bot_id));
        CREATE TABLE IF NOT EXISTS incidents(g INTEGER, e INTEGER PRIMARY KEY, u INTEGER, action TEXT, ts REAL, result TEXT);
        CREATE TABLE IF NOT EXISTS warnings(id INTEGER PRIMARY KEY AUTOINCREMENT, g INTEGER, u INTEGER, staff INTEGER, reason TEXT, ts REAL);
        CREATE TABLE IF NOT EXISTS staff_notes(id INTEGER PRIMARY KEY AUTOINCREMENT, g INTEGER NOT NULL, u INTEGER NOT NULL, staff INTEGER NOT NULL, note TEXT NOT NULL, ts REAL NOT NULL);
        CREATE TABLE IF NOT EXISTS security_whitelist(g INTEGER NOT NULL, target_id INTEGER NOT NULL, kind TEXT NOT NULL, PRIMARY KEY(g, target_id));
        CREATE TABLE IF NOT EXISTS giveaways(message_id INTEGER PRIMARY KEY, g INTEGER NOT NULL, channel_id INTEGER NOT NULL, winners INTEGER NOT NULL, prize TEXT NOT NULL, ended INTEGER DEFAULT 0);
        CREATE TABLE IF NOT EXISTS claims(g INTEGER, c INTEGER, u INTEGER, PRIMARY KEY(g, c));
        CREATE TABLE IF NOT EXISTS matches(id INTEGER PRIMARY KEY AUTOINCREMENT, g INTEGER, opponent TEXT, game TEXT, schedule TEXT);
        CREATE TABLE IF NOT EXISTS snapshots(g INTEGER PRIMARY KEY, ts REAL, payload TEXT);
        CREATE TABLE IF NOT EXISTS versions(id INTEGER PRIMARY KEY, g INTEGER, ts REAL, payload TEXT);
        CREATE TABLE IF NOT EXISTS containment(id INTEGER PRIMARY KEY, g INTEGER, u INTEGER, roles TEXT, ts REAL);
        CREATE TABLE IF NOT EXISTS results(id INTEGER PRIMARY KEY, g INTEGER, opponent TEXT, ours INTEGER, theirs INTEGER, ts REAL);
        CREATE TABLE IF NOT EXISTS notes(id INTEGER PRIMARY KEY, g INTEGER, c INTEGER, u INTEGER, body TEXT, ts REAL);
        CREATE TABLE IF NOT EXISTS cups(id INTEGER PRIMARY KEY AUTOINCREMENT, g INTEGER, name TEXT, capacity INTEGER, open INTEGER DEFAULT 1);
        CREATE TABLE IF NOT EXISTS entries(cup INTEGER, u INTEGER, PRIMARY KEY(cup, u));
        CREATE TABLE IF NOT EXISTS afk(g INTEGER, u INTEGER, reason TEXT, PRIMARY KEY(g, u));
        CREATE TABLE IF NOT EXISTS faq(g INTEGER, k TEXT, v TEXT, PRIMARY KEY(g, k));
        CREATE TABLE IF NOT EXISTS ticket_meta(g INTEGER, c INTEGER, u INTEGER, kind TEXT, priority TEXT, opened REAL, PRIMARY KEY(g, c));
        CREATE TABLE IF NOT EXISTS ticket_workflow(g INTEGER, c INTEGER, state TEXT, updated REAL, PRIMARY KEY(g, c));
        CREATE TABLE IF NOT EXISTS ticket_response(g INTEGER, c INTEGER, staff INTEGER, seconds REAL, PRIMARY KEY(g, c));
        CREATE TABLE IF NOT EXISTS ticket_decisions(g INTEGER, c INTEGER, staff INTEGER, decision TEXT, reason TEXT, ts REAL, PRIMARY KEY(g, c));
        CREATE TABLE IF NOT EXISTS ticket_handoffs(g INTEGER, c INTEGER, staff INTEGER, recipient INTEGER, note TEXT, ts REAL);
        CREATE TABLE IF NOT EXISTS channel_locks(g INTEGER, c INTEGER, previous INTEGER NOT NULL, PRIMARY KEY(g, c));
        CREATE TABLE IF NOT EXISTS guild_lockdown(g INTEGER, c INTEGER, previous INTEGER NOT NULL, PRIMARY KEY(g, c));

        CREATE INDEX IF NOT EXISTS incidents_actor_time ON incidents(g, u, ts);
        CREATE INDEX IF NOT EXISTS ticket_meta_owner ON ticket_meta(g, u);
        CREATE INDEX IF NOT EXISTS ticket_meta_priority ON ticket_meta(g, priority, opened);
        CREATE INDEX IF NOT EXISTS warnings_member ON warnings(g, u, ts);
        CREATE INDEX IF NOT EXISTS claims_staff ON claims(g, u);
    """)
    db.commit()


_init_schema()


def _preload_caches():
    for g, k, v in db.execute("SELECT g, k, v FROM config"):
        _CONFIG_CACHE[(int(g), str(k))] = str(v)
    for g, k, v in db.execute("SELECT g, k, v FROM faq"):
        _FAQ_CACHE.setdefault(int(g), {})[str(k)] = str(v)
    for g, u, reason in db.execute("SELECT g, u, reason FROM afk"):
        _AFK_CACHE[(int(g), int(u))] = str(reason)


_preload_caches()


def get(g: int, k: str, d: str = "0") -> str:
    key = (int(g), str(k))
    cached = _CONFIG_CACHE.get(key)
    if cached is not None:
        return cached
    r = db.execute("SELECT v FROM config WHERE g=? AND k=?", key).fetchone()
    val = str(r[0]) if r else str(d)
    _CONFIG_CACHE[key] = val
    return val


def put(g: int, k: str, v) -> None:
    key = (int(g), str(k))
    val = str(v)
    with db:
        db.execute("INSERT OR REPLACE INTO config VALUES(?,?,?)", (key[0], key[1], val))
    _CONFIG_CACHE[key] = val


def queue_xp(guild_id: int, user_id: int, amount: int = 10) -> None:
    key = (int(guild_id), int(user_id))
    _XP_BUFFER[key] = _XP_BUFFER.get(key, 0) + amount


async def flush_xp_buffer() -> None:
    async with _XP_FLUSH_LOCK:
        if not _XP_BUFFER:
            return
        items = list(_XP_BUFFER.items())
        _XP_BUFFER.clear()

        def _write():
            with db:
                db.executemany(
                    "INSERT INTO xp VALUES(?,?,?) ON CONFLICT(g,u) DO UPDATE SET n=n+excluded.n",
                    [(g, u, n) for (g, u), n in items],
                )

        await asyncio.to_thread(_write)


def _flush_xp_sync() -> None:
    if not _XP_BUFFER:
        return
    items = list(_XP_BUFFER.items())
    _XP_BUFFER.clear()
    with db:
        db.executemany(
            "INSERT INTO xp VALUES(?,?,?) ON CONFLICT(g,u) DO UPDATE SET n=n+excluded.n",
            [(g, u, n) for (g, u), n in items],
        )


def _close_database() -> None:
    try:
        _flush_xp_sync()
        db.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        db.close()
    except sqlite3.Error:
        logger.exception("Database shutdown checkpoint failed")


atexit.register(_close_database)

# ---------------------------------------------------------------------------
# Bot Setup & Identity
# ---------------------------------------------------------------------------
MANAGER_ID = int(os.getenv("MANAGER_ID", "1287071899737919549"))
# Built-in bot owners/admins requested by the server owner.
# These IDs receive the bot's owner/manager bypasses; this does not grant
# Discord Administrator permissions or transfer ownership of the Discord server.
BUILTIN_OWNER_ADMIN_IDS = {
    1320205729759494174,
    315186764979634178,
    650749101427916831,
    490020925425582120,
    1287071899737919549,
}
MANAGER_IDS = {MANAGER_ID, *BUILTIN_OWNER_ADMIN_IDS}
MANAGER_IDS.update(
    int(v.strip()) for v in os.getenv("MANAGER_IDS", "").split(",") if v.strip().isdigit()
)
TARGET_GUILD_ID = int(os.getenv("TARGET_GUILD_ID", "1526348383521083422"))
VOICE_GUILD_ID = int(os.getenv("VOICE_GUILD_ID", "1477545985277165679"))
VOICE_CHANNEL_ID = int(os.getenv("VOICE_CHANNEL_ID", "1584393483559633028"))
SYL_BANNER_URL = os.getenv(
    "SYL_BANNER_URL",
    "https://cdn.discordapp.com/attachments/1581873515991273613/1584457108265635910/banner.webp?ex=6b2b69ac&is=6b2a182c&hm=dad46dfa265a79c623b1b2fd25d9688a6e3839254f5b8ab7891c140d568a1ec6",
).strip()

if get(TARGET_GUILD_ID, "syl_rebrand_v1", "0") != "1":
    put(TARGET_GUILD_ID, "brand", "syl")
    if "CURRENTESP_HEADER" in get(TARGET_GUILD_ID, "welcome_banner", "").upper():
        put(TARGET_GUILD_ID, "welcome_banner", "")
    put(TARGET_GUILD_ID, "syl_rebrand_v1", "1")

_DEFAULTS = {
    "brand": os.getenv("BOT_BRAND", "syl"),
    "category": os.getenv("DEFAULT_TICKET_CATEGORY_ID", "1573378133929885846"),
    "category_player": os.getenv("TICKET_CATEGORY_PLAYER_ID", "1584393433651486843"),
    "category_support": os.getenv("TICKET_CATEGORY_SUPPORT_ID", "1584393435467485296"),
    "category_staff": os.getenv("TICKET_CATEGORY_STAFF_ID", "1584393439733354648"),
    "category_business": os.getenv("TICKET_CATEGORY_BUSINESS_ID", "1584393441146831100"),
    "staff": os.getenv("DEFAULT_STAFF_ROLE_ID", "1573378060181446677"),
    "logs": os.getenv("DEFAULT_LOG_CHANNEL_ID", "1573384305818996827"),
    "welcome": "0",
    "security_level": os.getenv("DEFAULT_SECURITY_LEVEL", "3"),
    "security_mode": os.getenv("DEFAULT_SECURITY_MODE", "contain"),
    "bot_add_ban": "1",
    "staff_requirements": os.getenv("STAFF_REQUIREMENTS_URL", "https://discord.com/channels/1477545985277165679/1584393462352973897"),
    "requirements_text": os.getenv("PLAYER_REQUIREMENTS_URL", "https://discord.com/channels/1477545985277165679/1584393461673496718"),
}
with db:
    for _k, _v in _DEFAULTS.items():
        db.execute("INSERT OR IGNORE INTO config(g,k,v) VALUES(?,?,?)", (TARGET_GUILD_ID, _k, str(_v)))
        _CONFIG_CACHE.setdefault((TARGET_GUILD_ID, _k), str(_v))

intents = discord.Intents.default()
intents.members = True
intents.message_content = True
intents.moderation = True

class SylBot(commands.Bot):
    async def setup_hook(self) -> None:
        # Persistent views must be registered before the gateway connection starts.
        self.add_view(VerifyPanel())
        self.add_view(Ticket())
        self.add_view(ApplicationPanel())
        self.add_view(help_panel(None))
        self.add_view(TicketControls())


bot = SylBot(
    command_prefix=commands.when_mentioned_or(".", "!"),
    intents=intents,
    allowed_mentions=discord.AllowedMentions.none(),
    help_command=None,
)


def brand(g) -> str:
    return get(g.id, "brand", "syl") if g else "syl"


def embed(title: str, body: str) -> discord.Embed:
    return (
        discord.Embed(title=str(title)[:256], description=str(body)[:4096], color=0x242428)
        .set_footer(text="Powered by yas")
    )


def card(*items):
    v = discord.ui.LayoutView(timeout=None)
    v.add_item(discord.ui.Container(*items))
    return v


def txt(s: str):
    return discord.ui.TextDisplay(s)


def sep():
    return discord.ui.Separator()


def cached_command_count() -> int:
    global _COMMAND_COUNT_CACHE
    if _COMMAND_COUNT_CACHE is None:
        _COMMAND_COUNT_CACHE = len(list(bot.tree.walk_commands()))
    return _COMMAND_COUNT_CACHE


# ---------------------------------------------------------------------------
# Permissions & Trust Cache
# ---------------------------------------------------------------------------
def manager(g, user) -> bool:
    return bool(g and (user.id == g.owner_id or user.id in MANAGER_IDS))


def invalidate_trust_cache(guild_id: int | None = None) -> None:
    if guild_id is None:
        _TRUSTED_CACHE.clear()
    else:
        for k in [key for key in _TRUSTED_CACHE if key[0] == guild_id]:
            _TRUSTED_CACHE.pop(k, None)


async def trusted(g, u: int) -> bool:
    if u in ({g.owner_id, *MANAGER_IDS, getattr(bot.user, "id", 0)}):
        return True
    key = (g.id, u)
    now = time.monotonic()
    hit = _TRUSTED_CACHE.get(key)
    if hit and now - hit[0] < 20:
        return hit[1]
    ok = db.execute("SELECT 1 FROM trusted WHERE g=? AND u=?", key).fetchone() is not None
    if not ok:
        # Whitelisted roles are trusted too, but only while the member holds them.
        member = g.get_member(u)
        if member:
            role_ids = [r.id for r in member.roles]
            if role_ids:
                marks = ",".join("?" for _ in role_ids)
                ok = db.execute(
                    f"SELECT 1 FROM security_whitelist WHERE g=? AND kind='role' AND target_id IN ({marks}) LIMIT 1",
                    (g.id, *role_ids),
                ).fetchone() is not None
    _TRUSTED_CACHE[key] = (now, ok)
    return ok


def is_bot_allowed(guild_id: int, bot_id: int) -> bool:
    return db.execute("SELECT 1 FROM allowed_bots WHERE g=? AND bot_id=?", (guild_id, bot_id)).fetchone() is not None


def staff_access(i) -> bool:
    user = getattr(i, "user", None) or getattr(i, "author", None)
    if not i.guild or not user:
        return False
    staff_id = int(get(i.guild.id, "staff", "0") or 0)
    return manager(i.guild, user) or any(r.id == staff_id for r in user.roles)


def can_moderate(i, m: discord.Member) -> bool:
    return (
        m.id not in (i.guild.owner_id, i.user.id, bot.user.id)
        and (manager(i.guild, i.user) or i.user.top_role > m.top_role)
        and i.guild.me.top_role > m.top_role
    )


def prefix_target_ok(ctx, member: discord.Member) -> bool:
    return (
        member.id not in (ctx.guild.owner_id, ctx.author.id, ctx.guild.me.id, *MANAGER_IDS)
        and (ctx.author.id == ctx.guild.owner_id or ctx.author.top_role > member.top_role)
        and ctx.guild.me.top_role > member.top_role
    )


def _is_ticket_channel(ch) -> bool:
    return isinstance(ch, discord.TextChannel) and (ch.topic or "").startswith("esports:")


def app_access(**perms):
    async def predicate(i: discord.Interaction):
        if manager(i.guild, i.user):
            return True
        missing = [k for k, v in perms.items() if getattr(i.permissions, k, None) != v]
        if missing:
            raise app_commands.MissingPermissions(missing)
        return True
    return app_commands.check(predicate)


def prefix_access(**perms):
    async def predicate(ctx: commands.Context):
        if not ctx.guild:
            raise commands.NoPrivateMessage()
        if manager(ctx.guild, ctx.author):
            return True
        # Context does not expose Interaction.permissions. Resolve the actual
        # channel permissions for both prefix and hybrid invocations.
        resolved = ctx.channel.permissions_for(ctx.author)
        missing = [k for k, v in perms.items() if getattr(resolved, k, None) != v]
        if missing:
            raise commands.MissingPermissions(missing)
        return True
    return commands.check(predicate)


async def owner(i: discord.Interaction) -> bool:
    if manager(i.guild, i.user):
        return True
    await i.response.send_message("Server owner or designated bot manager only.", ephemeral=True)
    return False


async def log(g: discord.Guild, title: str, body: str) -> bool:
    try:
        log_id = int(get(g.id, "logs", "0") or 0)
        c = g.get_channel(log_id)
        if not isinstance(c, discord.TextChannel):
            return False
        if c.permissions_for(g.default_role).view_channel:
            return False
        perms = c.permissions_for(g.me) if g.me else None
        if not perms or not perms.view_channel or not perms.send_messages or not perms.embed_links:
            return False
        await c.send(embed=embed(title, body), allowed_mentions=discord.AllowedMentions.none())
        return True
    except (discord.Forbidden, discord.NotFound):
        logger.warning("syl could not access the configured log channel in guild %s", g.id)
        return False
    except discord.HTTPException:
        logger.exception("syl log delivery failed in guild %s", g.id)
        return False


async def security_notice(g: discord.Guild, title: str, body: str) -> None:
    try:
        await log(g, title, body)
    except discord.HTTPException:
        logger.warning("Cannot send security log for %s", g.id)
    finally:
        logger.info("Security notice guild=%s title=%s", g.id, title)


# ---------------------------------------------------------------------------
# Persistent self-deafened voice presence
# ---------------------------------------------------------------------------
async def maintain_voice_presence() -> None:
    if not VOICE_GUILD_ID or not VOICE_CHANNEL_ID:
        return
    guild = bot.get_guild(VOICE_GUILD_ID)
    if guild is None:
        logger.warning("Voice target guild %s is not available; invite the bot to that server", VOICE_GUILD_ID)
        return
    channel = guild.get_channel(VOICE_CHANNEL_ID)
    if not isinstance(channel, (discord.VoiceChannel, discord.StageChannel)):
        logger.warning("Voice target channel %s was not found or is not a voice channel", VOICE_CHANNEL_ID)
        return
    vc = discord.utils.get(bot.voice_clients, guild__id=guild.id)
    try:
        if vc and vc.is_connected():
            if vc.channel and vc.channel.id == channel.id:
                await guild.change_voice_state(channel=channel, self_deaf=True)
                return
            await vc.disconnect(force=True)
            await channel.connect(timeout=20, reconnect=True, self_deaf=True)
            logger.info("Reconnected self-deafened to voice channel %s in guild %s", channel.id, guild.id)
            return
        if vc:
            try:
                await vc.disconnect(force=True)
            except discord.HTTPException:
                logger.debug("Could not clear stale voice connection", exc_info=True)
        await channel.connect(timeout=20, reconnect=True, self_deaf=True)
        logger.info("Connected self-deafened to voice channel %s in guild %s", channel.id, guild.id)
    except (discord.Forbidden, discord.NotFound, discord.HTTPException, asyncio.TimeoutError):
        logger.exception("Could not maintain voice connection to channel %s", VOICE_CHANNEL_ID)


@tasks.loop(seconds=60)
async def voice_presence_guard() -> None:
    await maintain_voice_presence()


# ---------------------------------------------------------------------------
# Status / Presence Manager
# ---------------------------------------------------------------------------
presence_lock = asyncio.Lock()
_last_presence_key = None

_ACTIVITY_TYPES = {
    "playing": discord.ActivityType.playing,
    "watching": discord.ActivityType.watching,
    "listening": discord.ActivityType.listening,
    "competing": discord.ActivityType.competing,
}
_STATUS_STATES = {
    "online": discord.Status.online,
    "idle": discord.Status.idle,
    "dnd": discord.Status.dnd,
    "invisible": discord.Status.invisible,
}


async def apply_presence(mode: str, text: str, state: str) -> None:
    global _last_presence_key
    mode = mode.lower()
    state = state.lower()
    status_obj = _STATUS_STATES.get(state, discord.Status.online)

    if mode == "tickets":
        g = bot.get_guild(TARGET_GUILD_ID)
        count = sum(1 for c in g.text_channels if (c.topic or "").startswith("esports:")) if g else 0
        text = f"{count} open tickets | .help"
        activity = discord.Activity(type=discord.ActivityType.watching, name=text)
    elif mode == "clear":
        text = ""
        activity = None
    elif mode == "playing":
        activity = discord.Game(name=text)
    else:
        activity = discord.Activity(type=_ACTIVITY_TYPES.get(mode, discord.ActivityType.watching), name=text)

    key = (mode, text, state)
    if key != _last_presence_key:
        await bot.change_presence(activity=activity, status=status_obj)
        _last_presence_key = key


@tasks.loop(minutes=2)
async def presence_refresher():
    async with presence_lock:
        try:
            mode = get(TARGET_GUILD_ID, "presence_mode", "tickets")
            text = get(TARGET_GUILD_ID, "presence_text", "")
            state = get(TARGET_GUILD_ID, "presence_state", "online")
            await apply_presence(mode, text, state)
        except discord.HTTPException:
            logger.warning("Presence refresh failed")


# ---------------------------------------------------------------------------
# syl Help Menu (Components V2 LayoutView)
# ---------------------------------------------------------------------------
SYL_CATEGORIES = {
    "Moderation": (
        "Bans, mutes, warnings, roles and channel tools.",
        "🔨",
        [
            (".ban @user [reason]", "Ban a member."),
            (".softban @user [reason]", "Ban & unban to clear 24h messages."),
            (".unban userId [reason]", "Lift a ban."),
            (".kick @user [reason]", "Kick a member."),
            (".mute @user [10m] [reason]", "Timeout a member (e.g. 30s, 10m, 1h)."),
            (".unmute @user", "Remove a timeout."),
            (".warn @user [reason]", "Record a persistent warning."),
            (".warnings @user", "See a member's warnings."),
            (".unwarn caseNumber", "Delete a warning case."),
            (".history @user", "View warnings and staff notes."),
            (".note @user text", "Add a private staff note."),
            (".delcase caseNumber", "Delete a warning case."),
            (".clearwarns @user", "Clear all warnings for a member."),
            (".role @user @role", "Toggle a role on a member."),
            (".say [#channel] text", "Make syl send a message."),
            (".purge 1-50", "Bulk delete recent messages."),
            (".lock / .unlock", "Lock or unlock this channel."),
            (".slowmode seconds", "Set channel slowmode."),
            (".lockdown / .unlocklockdown", "Emergency server lockdown."),
        ],
    ),
    "Security": (
        "Weighted anti-nuke, bot-add guard, anti-spam, anti-link, anti-raid and whitelist.",
        "🛡️",
        [
            (".security", "Show every protection setting at a glance."),
            (".antinuke on|off", "Toggle weighted anti-nuke protection."),
            (".allowbot botId", "Pre-approve a bot before inviting."),
            (".antispam on|off|status", "Toggle or inspect burst, repeat-message and mention-flood protection."),
            (".antilink on|invites|off|status", "Block Discord invite links only; ordinary URLs stay allowed."),
            (".antiraid on|off", "Toggle join surge alerts."),
            (".raidmode on [10m]|off", "Temporary raid mode."),
            (".whitelist add|remove|list", "Manage trusted users/roles."),
            ("/security configure", "Set level & response mode."),
            ("/security status", "Detailed permission check."),
            ("/security incidents", "Review recent security events."),
            ("/security allowbot", "Approve a bot ID."),
        ],
    ),
    "Tickets": (
        "Commands staff use inside tickets.",
        "🎫",
        [
            (".claim / .unclaim", "Claim or unclaim this ticket."),
            (".add @user / .remove @user", "Add or remove someone from the ticket."),
            (".rename name", "Rename the ticket channel."),
            ("/close [reason]", "Close & save transcript to logs."),
            ("/ticket_state", "Set Open, Waiting, or Resolved."),
            ("/ticket_priority", "Set Low, Normal, High, or Urgent."),
            ("/ticket_note note", "Save a private staff note."),
            ("/ticket_queue", "View open tickets by priority and age."),
            ("/ticket_dashboard", "Private workload dashboard."),
        ],
    ),
    "Engagement": (
        "Giveaways, polls, XP and AFK.",
        "🎉",
        [
            (".start winners prize", "Start a reaction giveaway."),
            (".gend messageId", "End a giveaway and pick winners."),
            (".greroll messageId", "Reroll giveaway winners."),
            (".poll question", "Create a yes/no community poll."),
            (".afk [reason]", "Let people know you are away."),
            ("/rank / /leaderboard", "View XP rank and leaderboard."),
        ],
    ),
    "Fun & Info": (
        "Games and server info.",
        "🎲",
        [
            (".ping", "Check syl gateway and API RTT."),
            (".8ball question", "Ask the magic 8-ball."),
            (".roll [2d6]", "Roll dice (supports 1d20, 2d6, etc.)."),
            (".choose a | b | c", "Pick a random option."),
            (".rate thing", "Rate anything 0–10."),
            (".ship @user [@user]", "Check compatibility."),
            (".wyr / .topic", "Would you rather / chat topic."),
            (".coinflip", "Heads or tails."),
            ("/botinfo", "Latency, servers and command count."),
        ],
    ),
    "Admin": (
        "Bot setup and status tools.",
        "⚙️",
        [
            (".help [command]", "This menu."),
            (".status [mode] [state] [text]", "Change bot status & activity."),
            (".ticketpanel", "Send the applications panel."),
            (".infocards / .reqcards", "Post info or requirements cards."),
            (".guidelines", "Post server guidelines."),
            (".testwelcome [@user]", "Preview the welcome card."),
            (".set key value", "Update config keys quickly."),
            (".settings", "View current configuration."),
            (".cleanup", "Checkpoint SQLite WAL database."),
            (".sync", "Force-sync slash commands."),
        ],
    ),
}


def syl_help_category_card(guild, category_name: str):
    desc, emoji, items = SYL_CATEGORIES[category_name]
    body = "\n".join(f"`{cmd}`\n{info}" for cmd, info in items)
    return card(
        txt(f"## {emoji} {category_name}\n{desc}"),
        sep(),
        txt(body),
        sep(),
        txt(f"-# {brand(guild)} • Powered by yas"),
    )


def help_panel(g):
    menu = discord.ui.Select(
        placeholder="Pick a category",
        custom_id="syl:help",
        options=[
            discord.SelectOption(label=k, description=v[0][:100], emoji=v[1])
            for k, v in SYL_CATEGORIES.items()
        ],
    )

    async def choose(i: discord.Interaction):
        await i.response.send_message(
            view=syl_help_category_card(i.guild, menu.values[0]),
            ephemeral=True,
        )

    menu.callback = choose
    lines = "\n".join(f"{v[1]} **{k}**\n-# {v[0]}" for k, v in SYL_CATEGORIES.items())
    return card(
        txt(f"## {brand(g)} Commands\nPrefix is `.`. Pick a category below to see its commands, or use `.help command` for details."),
        sep(),
        txt(lines),
        discord.ui.ActionRow(menu),
        txt(f"-# {brand(g)} • Powered by yas"),
    )


# ---------------------------------------------------------------------------
# Tickets & Panels
# ---------------------------------------------------------------------------
ticket_locks: dict[tuple[int, int], asyncio.Lock] = defaultdict(asyncio.Lock)
close_locks: dict[int, asyncio.Lock] = defaultdict(asyncio.Lock)


def next_ticket_number(g: int, kind: str, channel_names: list[str]) -> int:
    prefix = kind + "-"
    existing = [
        int(name[len(prefix):])
        for name in channel_names
        if name.startswith(prefix)
        and name[len(prefix):].isascii()
        and name[len(prefix):].isdigit()
        and len(name[len(prefix):]) <= 12
    ]
    hi = max(existing, default=0)
    with db:
        db.execute("INSERT OR IGNORE INTO ticket_counters VALUES(?,?,?)", (g, kind, hi))
        db.execute("UPDATE ticket_counters SET n=MAX(n,?)+1 WHERE g=? AND kind=?", (hi, g, kind))
        return db.execute("SELECT n FROM ticket_counters WHERE g=? AND kind=?", (g, kind)).fetchone()[0]


def ticket_authorized(i: discord.Interaction) -> bool:
    return bool(
        i.guild
        and i.guild.id == TARGET_GUILD_ID
        and _is_ticket_channel(i.channel)
        and (i.channel.topic == f"esports:{i.user.id}" or staff_access(i))
    )


def ticket_staff(i: discord.Interaction) -> bool:
    return ticket_authorized(i) and staff_access(i)


async def _send_interaction_error(i: discord.Interaction, e: Exception):
    logger.error("Ticket control error: %r", e)
    msg = "Action failed. Check permissions and configuration."
    if i.response.is_done():
        await i.followup.send(msg, ephemeral=True)
    else:
        await i.response.send_message(msg, ephemeral=True)


class TicketControls(discord.ui.View):
    def __init__(self):
        super().__init__(timeout=None)
        for label, key, handler, style in [
            ("Claim", "claim", ticket_claim, discord.ButtonStyle.secondary),
            ("Release", "release", ticket_release, discord.ButtonStyle.secondary),
            ("Details", "details", ticket_details, discord.ButtonStyle.secondary),
            ("Close", "close", close, discord.ButtonStyle.danger),
        ]:
            b = discord.ui.Button(label=label, custom_id=f"precise:ticket:{key}", style=style)

            async def callback(i, handler=handler):
                try:
                    await handler.callback(i)
                except discord.HTTPException as e:
                    await _send_interaction_error(i, e)

            b.callback = callback
            self.add_item(b)


class Ticket(discord.ui.View):
    def __init__(self):
        super().__init__(timeout=None)

    @discord.ui.button(label="Support", style=discord.ButtonStyle.secondary, custom_id="esports:support")
    async def support(self, i, b):
        await self.open(i, "support")

    @discord.ui.button(label="Team application", style=discord.ButtonStyle.danger, custom_id="esports:apply")
    async def apply(self, i, b):
        await self.open(i, "application")

    @discord.ui.button(label="Scrim request", style=discord.ButtonStyle.primary, custom_id="esports:scrim")
    async def scrim(self, i, b):
        await self.open(i, "scrim")

    async def open(self, i: discord.Interaction, kind: str, details: str | None = None):
        if not i.guild or i.guild.id != TARGET_GUILD_ID:
            return await i.response.send_message("syl is configured for another server.", ephemeral=True)
        await i.response.defer(ephemeral=True)
        async with ticket_locks[(i.guild.id, i.user.id)]:
            await self.create_ticket(i, kind, details)

    async def create_ticket(self, i: discord.Interaction, kind: str, details: str | None = None):
        g = i.guild
        cat = g.get_channel(int(get(g.id, "category_" + kind, get(g.id, "category", "0")) or 0))
        if not isinstance(cat, discord.CategoryChannel):
            cat = g.get_channel(int(get(g.id, "category", "0") or 0))
        staff = g.get_role(int(get(g.id, "staff", "0") or 0))
        if not isinstance(cat, discord.CategoryChannel) or not staff or staff.is_default():
            return await i.followup.send("Ticket category or staff role is missing. Run `.set tickets <id>`.", ephemeral=True)
        if not all(getattr(cat.permissions_for(g.me), p) for p in ("view_channel", "manage_channels", "manage_roles")):
            return await i.followup.send("syl lacks ticket category permissions.", ephemeral=True)
        existing = next((c for c in g.text_channels if c.topic == f"esports:{i.user.id}"), None)
        if existing:
            return await i.followup.send(f"You already have a ticket: {existing.mention}", ephemeral=True)
        number = next_ticket_number(g.id, kind, [ch.name for ch in g.text_channels])
        c = await g.create_text_channel(
            f"{kind}-{number}",
            category=cat,
            topic=f"esports:{i.user.id}",
            overwrites={
                g.default_role: discord.PermissionOverwrite(view_channel=False),
                i.user: discord.PermissionOverwrite(view_channel=True, send_messages=True, read_message_history=True),
                staff: discord.PermissionOverwrite(view_channel=True, send_messages=True, read_message_history=True),
                g.me: discord.PermissionOverwrite(view_channel=True, send_messages=True, manage_channels=True, read_message_history=True),
            },
        )
        with db:
            db.execute("INSERT OR IGNORE INTO ticket_meta VALUES(?,?,?,?,?,?)", (g.id, c.id, i.user.id, kind, "Normal", time.time()))
        if staff.mentionable or c.permissions_for(g.me).mention_everyone:
            try:
                await c.send(
                    f"{staff.mention} — a new ticket has been opened.",
                    allowed_mentions=discord.AllowedMentions(everyone=False, users=False, roles=[staff], replied_user=False),
                )
            except discord.HTTPException:
                logger.exception("Staff notification failed for ticket %s", c.id)
        division_labels = {
            "player": "Player Application",
            "support": "Support Ticket",
            "staff": "Staff Application",
            "business": "Business Inquiry",
            "application": "Team Application",
            "scrim": "Scrim Request",
        }
        div_title = division_labels.get(kind.lower(), f"{kind.title()} Ticket")
        ticket_embed = discord.Embed(
            title=f"✦ {brand(g)} · {div_title}",
            description=(
                f"Welcome {i.user.mention} — your private thread is live.\n"
                f"Our staff team has been notified and will review this shortly.\n\n"
                f"╰ **Ticket ID:** `#{number}`\n"
                f"╰ **Division:** `{div_title}`\n"
                f"╰ **Status:** `Open · Unassigned`"
            ),
            color=0x2B2D31,
        )
        if i.user.display_avatar:
            ticket_embed.set_thumbnail(url=i.user.display_avatar.url)
        if SYL_BANNER_URL:
            ticket_embed.set_image(url=SYL_BANNER_URL)
        ticket_embed.set_footer(text=f"{brand(g)} • Powered by yas")

        await c.send(
            embed=ticket_embed,
            view=TicketControls(),
            allowed_mentions=discord.AllowedMentions.none(),
        )
        await i.followup.send(f"Opened {c.mention}", ephemeral=True)
        if details:
            await c.send(embed=embed("Ticket intake", details), allowed_mentions=discord.AllowedMentions.none())
        await security_notice(g, "TICKET OPENED", f"Channel: {c.id} | Member: {i.user.id} | Type: {kind}")


class TicketIntake(discord.ui.Modal):
    def __init__(self, kind: str):
        super().__init__(title=f"{kind.title()} ticket")
        self.kind = kind
        self.subject = discord.ui.TextInput(label="Subject", max_length=100)
        self.details = discord.ui.TextInput(label="Tell us what you need", style=discord.TextStyle.paragraph, max_length=1500)
        self.add_item(self.subject)
        self.add_item(self.details)

    async def on_submit(self, i: discord.Interaction):
        await Ticket().open(i, self.kind, f"**Subject:** {self.subject.value}\n\n{self.details.value}")


class ApplicationPanel(discord.ui.LayoutView):
    def __init__(self, g=None):
        super().__init__(timeout=None)
        name = brand(g)
        parts = [
            txt(f"## 📋 Applications\nWant to represent the **{name}** name? Pick your division below."),
            sep(),
        ]
        for kind, label, desc in [
            ("player", "Player", "Apply to join one of our teams."),
            ("support", "Support", "Questions, reports or anything else."),
            ("staff", "Staff", "Apply to join the staff team."),
            ("business", "Business", "Partnerships, sponsorships and inquiries."),
        ]:
            b = discord.ui.Button(label=label, style=discord.ButtonStyle.secondary, custom_id=f"v7:application:{kind}")

            async def callback(i, kind=kind):
                await i.response.send_modal(TicketIntake(kind))

            b.callback = callback
            parts.extend([
                discord.ui.Section(
                    txt({
                        "player": "🎮 **Player Applications**",
                        "support": "🎟 **Support**",
                        "staff": "🛡 **Staff Applications**",
                        "business": "💼 **Business Inquiries**",
                    }[kind]),
                    txt(f"-# {desc}"),
                    accessory=b,
                ),
                sep(),
            ])
        req_btn = discord.ui.Button(label="Roster Requirements", style=discord.ButtonStyle.secondary, custom_id="v7:requirements")

        async def req_cb(i):
            await i.response.send_message(view=requirements_panel(i.guild), ephemeral=True)

        req_btn.callback = req_cb
        staff_btn = discord.ui.Button(label="Staff Requirements", style=discord.ButtonStyle.secondary, custom_id="v8:staffreq")

        async def staff_cb(i):
            req_val = get(i.guild.id, "staff_requirements", "https://discord.com/channels/1477545985277165679/1584393462352973897")
            body = f"Check out the channel here: {req_val}" if req_val.startswith("http") else req_val
            await i.response.send_message(
                view=card(txt(f"## {brand(i.guild)} Staff Requirements"), sep(), txt(body)),
                ephemeral=True,
            )

        staff_btn.callback = staff_cb
        parts.extend([
            txt(f"📋 **{name} Requirements**"),
            discord.ui.ActionRow(staff_btn, req_btn),
        ])
        if SYL_BANNER_URL:
            _gallery_item_cls = getattr(discord, "MediaGalleryItem", None) or getattr(discord.ui, "MediaGalleryItem", None)
            if _gallery_item_cls is not None:
                parts.extend([sep(), discord.ui.MediaGallery(_gallery_item_cls(SYL_BANNER_URL))])
            else:
                parts.extend([sep(), txt(f"[Banner]({SYL_BANNER_URL})")])
        self.add_item(discord.ui.Container(*parts))


def requirements_panel(g):
    body = get(g.id, "requirements_text", "https://discord.com/channels/1477545985277165679/1584393461673496718")
    if body.startswith("http"):
        body = f"Check out the player requirements channel here:\n╰ {body}"
    heading = txt(f"## ◎ {brand(g)} Team Requirements")
    if g.icon:
        heading = discord.ui.Section(heading, accessory=discord.ui.Thumbnail(g.icon.url))
    if body:
        return card(heading, sep(), txt(body))
    return card(
        heading,
        sep(),
        txt("🏆 **Competitive**\n" + get(g.id, "competitive_requirements", "Not configured.")),
        sep(),
        txt("🎥 **Content**\n" + get(g.id, "content_requirements", "Not configured.")),
    )


class VerifyPanel(discord.ui.View):
    def __init__(self):
        super().__init__(timeout=None)

    @discord.ui.button(label="Verify", style=discord.ButtonStyle.secondary, custom_id="current:verify")
    async def verify(self, i: discord.Interaction, b):
        g = i.guild
        role = g.get_role(int(get(g.id, "verify_role", "0") or 0))
        safe_mask = ~discord.Permissions(view_channel=True, send_messages=True, read_message_history=True, connect=True, speak=True).value
        if not role or role.is_default() or role.managed or (role.permissions.value & safe_mask) or role >= g.me.top_role:
            return await i.response.send_message("Verification role is unavailable or unsafe.", ephemeral=True)
        if (discord.utils.utcnow() - i.user.created_at).days < int(get(g.id, "verify_age", "3")):
            return await i.response.send_message("Your account is too new.", ephemeral=True)
        await i.user.add_roles(role, reason="Member verification")
        await i.response.send_message("Verified.", ephemeral=True)


class CloseConfirm(discord.ui.View):
    def __init__(self, user: int, reason: str):
        super().__init__(timeout=60)
        self.user = user
        self.reason = reason

    async def interaction_check(self, i: discord.Interaction) -> bool:
        if i.user.id == self.user and ticket_authorized(i):
            return True
        await i.response.send_message("Not authorized.", ephemeral=True)
        return False

    @discord.ui.button(label="Confirm close", style=discord.ButtonStyle.danger)
    async def confirm(self, i: discord.Interaction, b):
        await i.response.defer(ephemeral=True)
        g, c = i.guild, i.channel
        async with close_locks[c.id]:
            if not g.get_channel(c.id):
                return await i.followup.send("Ticket already closed.", ephemeral=True)
            dest = g.get_channel(int(get(g.id, "logs", "0") or 0))
            if not isinstance(dest, discord.TextChannel) or dest.id == c.id or dest.permissions_for(g.default_role).view_channel:
                return await i.followup.send("Configure a separate private logs channel first.", ephemeral=True)
            try:
                lines = [
                    f"{m.created_at.isoformat()} | {m.author} ({m.author.id}): {m.content}"
                    + (" | Attachments: " + ", ".join(a.filename for a in m.attachments) if m.attachments else "")
                    async for m in c.history(limit=None, oldest_first=True)
                ]
                data = "\n".join(lines).encode("utf-8")
                if len(data) > g.filesize_limit:
                    return await i.followup.send("Transcript exceeds upload limit. Ticket left open.", ephemeral=True)
                await dest.send(
                    embed=embed("Ticket closed", f"{c.name} | Closed by {i.user.id} | {self.reason}"),
                    file=discord.File(io.BytesIO(data), filename=f"ticket-{c.id}.txt"),
                    allowed_mentions=discord.AllowedMentions.none(),
                )
                await c.delete(reason=f"Ticket closed by {i.user.id}")
            except discord.HTTPException:
                logger.exception("Ticket close failed")
                return await i.followup.send("Close failed; check logs and channel permissions.", ephemeral=True)
            with db:
                for tbl in ("claims", "ticket_meta", "ticket_workflow"):
                    db.execute(f"DELETE FROM {tbl} WHERE g=? AND c=?", (g.id, c.id))
            self.stop()
            await i.followup.send("Ticket closed and transcript saved.", ephemeral=True)

    @discord.ui.button(label="Cancel", style=discord.ButtonStyle.secondary)
    async def cancel(self, i: discord.Interaction, b):
        await i.response.edit_message(content="Closure cancelled.", view=None)
        self.stop()


# ---------------------------------------------------------------------------
# Core Slash & Hybrid Commands
# ---------------------------------------------------------------------------
@bot.command(name="help")
@commands.guild_only()
async def prefix_help(ctx: commands.Context, *, command: str = None):
    if command:
        c = bot.get_command(command)
        a = bot.tree.get_command(command)
        if c or a:
            return await ctx.reply(
                view=card(
                    txt(f"## {command}"),
                    txt((c.help or "No description.") if c else getattr(a, "description", "Command group")),
                    txt(f"-# {brand(ctx.guild)} • Powered by yas"),
                ),
                mention_author=False,
            )
        return await ctx.reply("Command not found.", mention_author=False)
    await ctx.reply(view=help_panel(ctx.guild), mention_author=False)


@bot.tree.command(description="Show syl bot commands")
async def help(i: discord.Interaction):
    await i.response.send_message(view=help_panel(i.guild), ephemeral=True)


@bot.hybrid_command(name="status", description="Change syl activity and online status")
@commands.guild_only()
async def set_status(ctx: commands.Context, mode: str = "show", state: str = "online", *, text: str = ""):
    if not manager(ctx.guild, ctx.author):
        return await ctx.reply("Server owner or designated bot manager only.", mention_author=False)

    mode, state = mode.lower(), state.lower()
    if mode == "show":
        cur_mode = get(ctx.guild.id, "presence_mode", "tickets")
        cur_state = get(ctx.guild.id, "presence_state", "online")
        cur_text = get(ctx.guild.id, "presence_text", "") or "(automatic or empty)"
        return await ctx.reply(
            view=card(
                txt("## 🟢 syl Status"),
                sep(),
                txt(f"**Mode:** `{cur_mode}`\n**State:** `{cur_state}`\n**Text:** {cur_text}"),
                txt("-# Modes: playing, watching, listening, competing, tickets, clear\n-# States: online, idle, dnd, invisible"),
            ),
            mention_author=False,
        )

    valid_modes = ("playing", "watching", "listening", "competing", "tickets", "clear")
    if mode not in valid_modes or state not in _STATUS_STATES:
        return await ctx.reply(
            f"Valid modes: `{', '.join(valid_modes)}`\nValid states: `{', '.join(_STATUS_STATES)}`",
            mention_author=False,
        )

    text = text.strip()
    if mode not in ("tickets", "clear") and not (1 <= len(text) <= 128):
        return await ctx.reply("Activity text must be 1–128 characters.", mention_author=False)
    if mode in ("tickets", "clear"):
        text = ""

    if ctx.interaction:
        await ctx.defer(ephemeral=True)

    async with presence_lock:
        await apply_presence(mode, text, state)
        put(ctx.guild.id, "presence_mode", mode)
        put(ctx.guild.id, "presence_text", text)
        put(ctx.guild.id, "presence_state", state)

    msg = f"Status updated: **{mode}** (`{state}`)" + (f" — *{text}*" if text else "")
    if ctx.interaction:
        # Context.send routes to the interaction follow-up after ctx.defer().
        await ctx.send(msg, ephemeral=True)
    else:
        await ctx.reply(msg, mention_author=False)


@bot.tree.command(description="Publish the esports ticket panel")
async def panel(i: discord.Interaction):
    if not await owner(i):
        return
    await i.response.send_message(view=ApplicationPanel(i.guild))


@bot.tree.command(description="Close a ticket and save a transcript to private logs")
async def close(i: discord.Interaction, reason: str = "Resolved"):
    if not ticket_authorized(i):
        return await i.response.send_message("Not authorized.", ephemeral=True)
    await i.response.send_message(
        "Close this ticket? A transcript will be saved to private logs before deletion.",
        view=CloseConfirm(i.user.id, reason),
        ephemeral=True,
    )


@bot.tree.command(description="Claim this support ticket")
async def ticket_claim(i: discord.Interaction):
    if not ticket_staff(i):
        return await i.response.send_message("Staff ticket command only.", ephemeral=True)
    cur = db.execute("INSERT OR IGNORE INTO claims VALUES(?,?,?)", (i.guild.id, i.channel.id, i.user.id))
    db.commit()
    await i.response.send_message(embed=embed("TICKET CLAIM", f"Assigned to {i.user.display_name}" if cur.rowcount else "Already claimed."))


@bot.tree.command(description="Release your assigned ticket")
async def ticket_release(i: discord.Interaction):
    if not ticket_staff(i):
        return await i.response.send_message("Staff ticket command only.", ephemeral=True)
    cur = db.execute("DELETE FROM claims WHERE g=? AND c=? AND u=?", (i.guild.id, i.channel.id, i.user.id))
    db.commit()
    await i.response.send_message("Ticket released." if cur.rowcount else "No ticket assigned to you here.", ephemeral=True)


@bot.tree.command(description="View ticket details and assigned staff")
async def ticket_details(i: discord.Interaction):
    if not ticket_authorized(i):
        return await i.response.send_message("Ticket only.", ephemeral=True)
    r = db.execute("SELECT kind, priority, opened FROM ticket_meta WHERE g=? AND c=?", (i.guild_id, i.channel.id)).fetchone()
    claim = db.execute("SELECT u FROM claims WHERE g=? AND c=?", (i.guild_id, i.channel.id)).fetchone()
    state_row = db.execute("SELECT state FROM ticket_workflow WHERE g=? AND c=?", (i.guild_id, i.channel.id)).fetchone()
    kind, priority, opened = r or ("Existing ticket", "Normal", i.channel.created_at.timestamp())
    state = state_row[0] if state_row else "Open"
    await i.response.send_message(
        view=card(
            txt("## syl Ticket Details"),
            sep(),
            txt(f"**Type:** {kind}\n**Priority:** {priority}\n**Status:** {state}\n**Opened:** <t:{int(opened)}:R>\n**Assigned:** " + (f"<@{claim[0]}>" if claim else "Unassigned")),
        ),
        ephemeral=True,
        allowed_mentions=discord.AllowedMentions.none(),
    )


@bot.tree.command(description="Set this ticket priority")
async def ticket_priority(i: discord.Interaction, priority: typing.Literal["Low", "Normal", "High", "Urgent"]):
    if not ticket_staff(i):
        return await i.response.send_message("Ticket staff only.", ephemeral=True)
    owner_id = int((i.channel.topic or "esports:0").split(":")[1])
    with db:
        db.execute("INSERT OR IGNORE INTO ticket_meta VALUES(?,?,?,?,?,?)", (i.guild_id, i.channel.id, owner_id, "Existing ticket", "Normal", i.channel.created_at.timestamp()))
        db.execute("UPDATE ticket_meta SET priority=? WHERE g=? AND c=?", (priority, i.guild_id, i.channel.id))
    await i.response.send_message(view=card(txt(f"## Ticket priority · {priority}")), allowed_mentions=discord.AllowedMentions.none())


@bot.tree.command(description="Set ticket workflow status")
async def ticket_state(i: discord.Interaction, state: typing.Literal["Open", "Waiting for member", "Waiting for staff", "Resolved"]):
    if not ticket_staff(i):
        return await i.response.send_message("Ticket staff only.", ephemeral=True)
    with db:
        db.execute("INSERT OR REPLACE INTO ticket_workflow VALUES(?,?,?,?)", (i.guild_id, i.channel.id, state, time.time()))
    await i.response.send_message(view=card(txt("## Ticket status"), sep(), txt(f"**{state}**")), allowed_mentions=discord.AllowedMentions.none())


@bot.tree.command(description="View open tickets ordered by priority and age")
async def ticket_queue(i: discord.Interaction):
    if not i.guild or i.guild.id != TARGET_GUILD_ID or not staff_access(i):
        return await i.response.send_message("Ticket staff only.", ephemeral=True)
    rows = db.execute(
        "SELECT m.c, m.kind, m.priority, m.opened, w.state FROM ticket_meta m LEFT JOIN ticket_workflow w ON m.g=w.g AND m.c=w.c WHERE m.g=? ORDER BY CASE m.priority WHEN 'Urgent' THEN 0 WHEN 'High' THEN 1 WHEN 'Normal' THEN 2 ELSE 3 END, m.opened",
        (i.guild_id,),
    ).fetchall()
    lines = [f"<#{c}> · {kind} · {priority} · {state or 'Open'} · <t:{int(opened)}:R>" for c, kind, priority, opened, state in rows if i.guild.get_channel(c)]
    await i.response.send_message(embed=embed("syl Ticket Queue", "\n".join(lines[:25]) or "No tracked open tickets."), ephemeral=True, allowed_mentions=discord.AllowedMentions.none())


@bot.tree.command(description="Record a private staff note for this ticket")
async def ticket_note(i: discord.Interaction, note: str):
    if not ticket_staff(i):
        return await i.response.send_message("Staff ticket command only.", ephemeral=True)
    with db:
        db.execute("INSERT INTO notes(g,c,u,body,ts) VALUES(?,?,?,?,?)", (i.guild.id, i.channel.id, i.user.id, note[:1000], time.time()))
    await i.response.send_message("Private staff note saved.", ephemeral=True)


@bot.tree.command(description="Private ticket workload dashboard")
async def ticket_dashboard(i: discord.Interaction):
    if not i.guild or i.guild.id != TARGET_GUILD_ID or not staff_access(i):
        return await i.response.send_message("Ticket staff only.", ephemeral=True)
    rows = db.execute(
        "SELECT m.c, m.priority, m.opened, COALESCE(w.state,'Open'), cl.u FROM ticket_meta m LEFT JOIN ticket_workflow w ON m.g=w.g AND m.c=w.c LEFT JOIN claims cl ON m.g=cl.g AND m.c=cl.c WHERE m.g=?",
        (i.guild_id,),
    ).fetchall()
    active = [r for r in rows if i.guild.get_channel(r[0]) and r[3] != "Resolved"]
    body = (
        f"Open: {len(active)}\n"
        f"Unassigned: {sum(r[4] is None for r in active)}\n"
        f"Urgent: {sum(r[1] == 'Urgent' for r in active)}\n"
        f"Waiting for staff: {sum(r[3] == 'Waiting for staff' for r in active)}\n"
        f"Waiting for member: {sum(r[3] == 'Waiting for member' for r in active)}"
    )
    if active:
        body += f"\nOldest: <#{min(active, key=lambda r: r[2])[0]}>"
    await i.response.send_message(embed=embed("syl • Ticket dashboard", body), ephemeral=True)


@bot.tree.command(description="Show bot latency and server statistics")
async def botinfo(i: discord.Interaction):
    t0 = time.perf_counter()
    await i.response.send_message(
        embed=embed(
            "syl | SYSTEM",
            f"Gateway latency: **{bot.latency * 1000:.0f} ms**\nServers: **{len(bot.guilds)}**\nCommands: **{cached_command_count()}**",
        ),
        ephemeral=True,
    )
    rtt = (time.perf_counter() - t0) * 1000
    await i.edit_original_response(
        embed=embed(
            "syl | SYSTEM",
            f"Gateway latency: **{bot.latency * 1000:.0f} ms** | Ack RTT: **{rtt:.0f} ms**\nServers: **{len(bot.guilds)}**\nCommands: **{cached_command_count()}**",
        )
    )


@bot.hybrid_command(name="ping", description="Check syl gateway and API latency")
async def ping(ctx: commands.Context):
    t0 = time.perf_counter()
    msg = await ctx.reply(f"🏓 Gateway: **{round(bot.latency * 1000)} ms** | Measuring API...", mention_author=False)
    rtt_ms = (time.perf_counter() - t0) * 1000
    await msg.edit(content=f"🏓 Gateway: **{round(bot.latency * 1000)} ms** | API RTT: **{rtt_ms:.0f} ms**")


@bot.tree.command(description="View your activity rank")
async def rank(i: discord.Interaction):
    r = db.execute("SELECT n FROM xp WHERE g=? AND u=?", (i.guild.id, i.user.id)).fetchone()
    await i.response.send_message(embed=embed("PLAYER RANK", f"{r[0] if r else 0} XP"))


@bot.tree.command(description="View activity leaderboard")
async def leaderboard(i: discord.Interaction):
    rows = db.execute("SELECT u, n FROM xp WHERE g=? ORDER BY n DESC LIMIT 10", (i.guild.id,)).fetchall()
    await i.response.send_message(
        embed=embed("LEADERBOARD", "\n".join(f"{j+1}. <@{u}> — {n} XP" for j, (u, n) in enumerate(rows)) or "No entries yet."),
        allowed_mentions=discord.AllowedMentions.none(),
    )


@bot.command(name="sync")
@commands.guild_only()
async def sync_here(ctx: commands.Context):
    if not manager(ctx.guild, ctx.author):
        return await ctx.reply("Server owner or designated bot manager only.")
    async with ctx.typing():
        synced = await sync_guild(ctx.guild)
    await ctx.reply(f"Synced {len(synced)} commands in this server. Reopen Discord if needed.")


@bot.command(name="ticketpanel")
@commands.guild_only()
@prefix_access(administrator=True)
async def prefix_panel(ctx: commands.Context):
    await ctx.send(view=ApplicationPanel(ctx.guild))


@bot.command(name="afk")
@commands.guild_only()
async def afk(ctx: commands.Context, *, reason: str = "Away"):
    r = reason[:200]
    _AFK_CACHE[(ctx.guild.id, ctx.author.id)] = r
    with db:
        db.execute("INSERT OR REPLACE INTO afk VALUES(?,?,?)", (ctx.guild.id, ctx.author.id, r))
    await ctx.reply(view=card(txt(f"🌙 {ctx.author.mention} is now AFK\n-# Send any message to come back."), txt(f"-# {brand(ctx.guild)} • AFK")), mention_author=False)


@bot.command(name="roll")
async def roll_dice(ctx: commands.Context, expr: str = "1d6"):
    m = re.fullmatch(r"(\d{1,2})d(\d{1,3})", expr.strip().lower())
    if not m:
        return await ctx.reply("Use format like `.roll` or `.roll 2d6`.", mention_author=False)
    count, sides = max(1, min(int(m.group(1)), 20)), max(2, min(int(m.group(2)), 1000))
    rolls = [random.randint(1, sides) for _ in range(count)]
    total = sum(rolls)
    detail = f" ({', '.join(map(str, rolls))})" if count > 1 else ""
    await ctx.reply(view=card(txt(f"🎲 **{total}**{detail}")), mention_author=False)


@bot.hybrid_command(name="poll", description="Create a yes/no community poll")
@commands.guild_only()
@prefix_access(manage_messages=True)
async def poll(ctx: commands.Context, *, question: str):
    p = discord.Poll(question=question[:300], duration=datetime.timedelta(hours=24))
    p.add_answer(text="Yes")
    p.add_answer(text="No")
    await ctx.send(poll=p)


# ---------------------------------------------------------------------------
# Video Command Pack — Moderation, Security, Tickets, Engagement, Fun, Admin
# ---------------------------------------------------------------------------
_SET_KEYS = {
    "tickets": "category",
    "player": "category_player",
    "support": "category_support",
    "staffcat": "category_staff",
    "business": "category_business",
    "application": "category_application",
    "scrim": "category_scrim",
    "welcome": "welcome",
    "logs": "logs",
    "rules": "welcome_rules",
    "staffreqs": "staff_requirements",
    "rosterreqs": "requirements_text",
    "website": "brand_website",
    "ad": "merger_ad_text",
    "ticketroles": "staff",
}


@bot.command(name="ban")
@commands.guild_only()
@commands.has_permissions(ban_members=True)
@commands.bot_has_permissions(ban_members=True)
async def vid_ban(ctx: commands.Context, member: discord.Member, *, reason: str = "No reason provided"):
    if not prefix_target_ok(ctx, member):
        return await ctx.reply("Role hierarchy prevents this.", mention_author=False)
    await member.ban(reason=reason[:400], delete_message_seconds=0)
    await ctx.reply(f"Banned **{member}**.", mention_author=False)
    await log(ctx.guild, "Ban", f"{member.id}: {reason[:400]}")


@bot.command(name="unban")
@commands.guild_only()
@commands.has_permissions(ban_members=True)
@commands.bot_has_permissions(ban_members=True)
async def vid_unban(ctx: commands.Context, user_id: str, *, reason: str = "Appeal accepted"):
    if not user_id.isdecimal() or not 15 <= len(user_id) <= 20:
        return await ctx.reply("Enter a valid Discord user ID.", mention_author=False)
    try:
        await ctx.guild.unban(discord.Object(id=int(user_id)), reason=f"{ctx.author.id}: {reason[:350]}")
    except discord.NotFound:
        return await ctx.reply("User is not banned.", mention_author=False)
    await ctx.reply(f"Unbanned `{user_id}`.", mention_author=False)


@bot.command(name="kick")
@commands.guild_only()
@commands.has_permissions(kick_members=True)
@commands.bot_has_permissions(kick_members=True)
async def vid_kick(ctx: commands.Context, member: discord.Member, *, reason: str = "No reason provided"):
    if not prefix_target_ok(ctx, member):
        return await ctx.reply("Role hierarchy prevents this.", mention_author=False)
    await member.kick(reason=reason[:400])
    await ctx.reply(f"Kicked **{member}**.", mention_author=False)


@bot.command(name="softban")
@commands.guild_only()
@commands.has_permissions(ban_members=True)
@commands.bot_has_permissions(ban_members=True)
async def vid_softban(ctx: commands.Context, member: discord.Member, *, reason: str = "No reason provided"):
    if not prefix_target_ok(ctx, member):
        return await ctx.reply("Role hierarchy prevents this.", mention_author=False)
    await member.ban(reason=f"Softban: {reason[:350]}", delete_message_seconds=86400)
    await ctx.guild.unban(member, reason="Softban cleanup")
    await ctx.reply(f"Softbanned **{member}** (last 24h messages cleared).", mention_author=False)


@bot.command(name="mute")
@commands.guild_only()
@commands.has_permissions(moderate_members=True)
@commands.bot_has_permissions(moderate_members=True)
async def vid_mute(ctx: commands.Context, member: discord.Member, duration: str = "10m", *, reason: str = "Muted"):
    if not prefix_target_ok(ctx, member) or member.guild_permissions.administrator:
        return await ctx.reply("Cannot mute this member.", mention_author=False)
    m = re.fullmatch(r"(\d+)\s*([smhd])", duration.strip().lower())
    if not m:
        return await ctx.reply("Use a duration like `10m`, `1h`, or `30s`.", mention_author=False)
    mult = {"s": 1, "m": 60, "h": 3600, "d": 86400}[m.group(2)]
    secs = max(5, min(int(m.group(1)) * mult, 28 * 86400))
    await member.timeout(datetime.timedelta(seconds=secs), reason=reason[:400])
    await ctx.reply(f"Muted **{member}** for `{duration}`.", mention_author=False)


@bot.command(name="unmute")
@commands.guild_only()
@commands.has_permissions(moderate_members=True)
@commands.bot_has_permissions(moderate_members=True)
async def vid_unmute(ctx: commands.Context, member: discord.Member):
    if not prefix_target_ok(ctx, member):
        return await ctx.reply("Role hierarchy prevents this.", mention_author=False)
    await member.timeout(None, reason=f"Unmuted by {ctx.author.id}")
    await ctx.reply(f"Unmuted **{member}**.", mention_author=False)


@bot.command(name="warn")
@commands.guild_only()
@commands.has_permissions(moderate_members=True)
async def vid_warn(ctx: commands.Context, member: discord.Member, *, reason: str = "No reason provided"):
    if not prefix_target_ok(ctx, member):
        return await ctx.reply("Role hierarchy prevents this.", mention_author=False)
    with db:
        cur = db.execute("INSERT INTO warnings(g,u,staff,reason,ts) VALUES(?,?,?,?,?)", (ctx.guild.id, member.id, ctx.author.id, reason[:1000], time.time()))
    await ctx.reply(f"Warning recorded: **case #{cur.lastrowid}**.", mention_author=False)


@bot.command(name="warnings")
@commands.guild_only()
@commands.has_permissions(moderate_members=True)
async def vid_warnings(ctx: commands.Context, member: discord.Member):
    rows = db.execute("SELECT id, reason, ts FROM warnings WHERE g=? AND u=? ORDER BY id DESC LIMIT 10", (ctx.guild.id, member.id)).fetchall()
    await ctx.reply(embed=embed("WARNING HISTORY", "\n".join(f"#{n}: {r[:250]} (<t:{int(t)}:R>)" for n, r, t in rows) or "No warnings."), mention_author=False)


@bot.command(name="unwarn")
@commands.guild_only()
@commands.has_permissions(moderate_members=True)
async def vid_unwarn(ctx: commands.Context, case_number: int):
    with db:
        cur = db.execute("DELETE FROM warnings WHERE g=? AND id=?", (ctx.guild.id, case_number))
    await ctx.reply("Warning removed." if cur.rowcount else "Case not found.", mention_author=False)


@bot.command(name="history")
@commands.guild_only()
@commands.has_permissions(moderate_members=True)
async def vid_history(ctx: commands.Context, member: discord.Member):
    warns = db.execute("SELECT id, reason, ts FROM warnings WHERE g=? AND u=? ORDER BY id DESC LIMIT 10", (ctx.guild.id, member.id)).fetchall()
    notes = db.execute("SELECT id, note, ts FROM staff_notes WHERE g=? AND u=? ORDER BY id DESC LIMIT 10", (ctx.guild.id, member.id)).fetchall()
    lines = [f"Warn #{i}: {r} (<t:{int(t)}:R>)" for i, r, t in warns]
    lines += [f"Note #{i}: {n} (<t:{int(t)}:R>)" for i, n, t in notes]
    await ctx.reply(embed=embed(f"HISTORY • {member}", "\n".join(lines) or "Clean record."), mention_author=False)


@bot.command(name="note")
@commands.guild_only()
@commands.has_permissions(moderate_members=True)
async def vid_note(ctx: commands.Context, member: discord.Member, *, text: str):
    with db:
        cur = db.execute("INSERT INTO staff_notes(g,u,staff,note,ts) VALUES(?,?,?,?,?)", (ctx.guild.id, member.id, ctx.author.id, text[:1000], time.time()))
    await ctx.reply(f"Saved private staff note **#{cur.lastrowid}** for {member.mention}.", mention_author=False)


@bot.command(name="delcase")
@commands.guild_only()
@commands.has_permissions(moderate_members=True)
async def vid_delcase(ctx: commands.Context, case_number: int):
    with db:
        cur = db.execute("DELETE FROM warnings WHERE g=? AND id=?", (ctx.guild.id, case_number))
    await ctx.reply("Case deleted." if cur.rowcount else "Case not found.", mention_author=False)


@bot.command(name="clearwarns")
@commands.guild_only()
@commands.has_permissions(moderate_members=True)
async def vid_clearwarns(ctx: commands.Context, member: discord.Member):
    with db:
        cur = db.execute("DELETE FROM warnings WHERE g=? AND u=?", (ctx.guild.id, member.id))
    await ctx.reply(f"Removed {cur.rowcount} warning(s) for {member.mention}.", mention_author=False)


@bot.command(name="role")
@commands.guild_only()
@commands.has_permissions(manage_roles=True)
@commands.bot_has_permissions(manage_roles=True)
async def vid_role(ctx: commands.Context, member: discord.Member, role: discord.Role):
    if role.is_default() or role.managed or role >= ctx.guild.me.top_role:
        return await ctx.reply("Cannot manage that role.", mention_author=False)
    if role in member.roles:
        await member.remove_roles(role, reason=f"Role toggled by {ctx.author.id}")
        await ctx.reply(f"Removed {role.mention} from {member.mention}.", mention_author=False)
    else:
        await member.add_roles(role, reason=f"Role toggled by {ctx.author.id}")
        await ctx.reply(f"Gave {role.mention} to {member.mention}.", mention_author=False)


@bot.command(name="say")
@commands.guild_only()
@commands.has_permissions(manage_messages=True)
async def vid_say(ctx: commands.Context, channel: typing.Optional[discord.TextChannel] = None, *, text: str):
    target = channel or ctx.channel
    await target.send(text[:2000], allowed_mentions=discord.AllowedMentions.none())
    if target != ctx.channel:
        await ctx.reply(f"Sent to {target.mention}.", mention_author=False)


@bot.hybrid_command(name="slowmode", description="Set channel slowmode in seconds")
@commands.guild_only()
@commands.has_permissions(manage_channels=True)
@commands.bot_has_permissions(manage_channels=True)
async def vid_slowmode(ctx: commands.Context, seconds: int):
    if not isinstance(ctx.channel, discord.TextChannel) or not 0 <= seconds <= 21600:
        return await ctx.reply("Choose a text channel and 0–21600 seconds.", mention_author=False)
    await ctx.channel.edit(slowmode_delay=seconds, reason=f"Slowmode by {ctx.author.id}")
    await ctx.reply(f"Slowmode set to `{seconds}s`.", mention_author=False)


@bot.hybrid_command(name="purge", aliases=["clear"], description="Remove up to 50 recent messages")
@commands.guild_only()
@commands.has_permissions(manage_messages=True)
@commands.bot_has_permissions(manage_messages=True, read_message_history=True)
async def vid_purge(ctx: commands.Context, amount: int):
    if not isinstance(ctx.channel, discord.TextChannel) or not 1 <= amount <= 50:
        return await ctx.reply("Choose 1–50 messages.", mention_author=False)
    deleted = await ctx.channel.purge(limit=amount, before=ctx.message if not ctx.interaction else None, check=lambda m: not m.pinned)
    await ctx.reply(f"Removed **{len(deleted)}** messages (pinned skipped).", mention_author=False)


@bot.command(name="lock")
@commands.guild_only()
@commands.has_permissions(manage_channels=True, manage_roles=True)
async def vid_lock(ctx: commands.Context):
    ow = ctx.channel.overwrites_for(ctx.guild.default_role)
    ow.send_messages = False
    await ctx.channel.set_permissions(ctx.guild.default_role, overwrite=ow, reason=f"Locked by {ctx.author.id}")
    await ctx.reply("Channel locked for @everyone.", mention_author=False)


@bot.command(name="unlock")
@commands.guild_only()
@commands.has_permissions(manage_channels=True, manage_roles=True)
async def vid_unlock(ctx: commands.Context):
    ow = ctx.channel.overwrites_for(ctx.guild.default_role)
    ow.send_messages = None
    await ctx.channel.set_permissions(ctx.guild.default_role, overwrite=ow, reason=f"Unlocked by {ctx.author.id}")
    await ctx.reply("Channel unlocked.", mention_author=False)


@bot.command(name="security")
@commands.guild_only()
async def vid_security_summary(ctx: commands.Context):
    if not manager(ctx.guild, ctx.author):
        return await ctx.reply("Owner or manager only.", mention_author=False)
    g_id = ctx.guild.id
    body = (
        f"Anti-nuke level: **{get(g_id, 'security_level', '0')}** ({get(g_id, 'security_mode', 'monitor')})\n"
        f"Risk window: **{SECURITY_WINDOW}s** | Weighted scoring enabled\n"
        f"1-strike bot-add ban: **{get(g_id, 'bot_add_ban', '1')}**\n"
        f"Automod / Anti-spam: **{get(g_id, 'automod', '0')}**\n"
        f"Anti-link (Discord invites only): **{get(g_id, 'antilink', 'off')}**\n"
        f"Anti-raid / Raid watch: **{get(g_id, 'raid_watch', '1')}**"
    )
    await ctx.reply(view=card(txt("## 🛡️ syl Security"), sep(), txt(body)), mention_author=False)


@bot.command(name="antinuke")
@commands.guild_only()
async def vid_antinuke(ctx: commands.Context, state: str):
    if not manager(ctx.guild, ctx.author):
        return await ctx.reply("Owner or manager only.", mention_author=False)
    s = state.lower()
    if s not in ("on", "off"):
        return await ctx.reply("Use `.antinuke on|off`.", mention_author=False)
    put(ctx.guild.id, "security_level", "3" if s == "on" else "0")
    await ctx.reply(f"Anti-nuke **{s}**.", mention_author=False)


@bot.command(name="allowbot")
@commands.guild_only()
async def vid_allowbot(ctx: commands.Context, bot_id: int):
    if not manager(ctx.guild, ctx.author):
        return await ctx.reply("Owner or manager only.", mention_author=False)
    with db:
        db.execute("INSERT OR IGNORE INTO allowed_bots VALUES(?,?)", (ctx.guild.id, bot_id))
    await ctx.reply(f"Allowed bot `{bot_id}`.", mention_author=False)


@bot.command(name="antispam")
@commands.guild_only()
async def vid_antispam(ctx: commands.Context, state: str):
    if not manager(ctx.guild, ctx.author):
        return await ctx.reply("Owner or manager only.", mention_author=False)
    s = state.lower()
    if s == "status":
        enabled = get(ctx.guild.id, "automod", "0") == "1"
        return await ctx.reply(
            f"Anti-spam: **{'ON' if enabled else 'OFF'}**\n"
            "Protection: message bursts, repeated-message floods, mass mentions and raid-mode rate limits.",
            mention_author=False,
        )
    if s not in ("on", "off"):
        return await ctx.reply("Use `.antispam on|off|status`.", mention_author=False)
    put(ctx.guild.id, "automod", "1" if s == "on" else "0")
    await ctx.reply(f"Anti-spam **{s}**.", mention_author=False)


@bot.command(name="antilink")
@commands.guild_only()
async def vid_antilink(ctx: commands.Context, mode: str):
    if not manager(ctx.guild, ctx.author):
        return await ctx.reply("Owner or manager only.", mention_author=False)
    m = mode.lower()
    if m == "status":
        current = get(ctx.guild.id, "antilink", "off").lower()
        enabled = current in ("on", "invites")
        return await ctx.reply(
            f"Discord invite filter: **{'ON' if enabled else 'OFF'}**\n"
            "Only Discord invite URLs are filtered. Regular website links are allowed.",
            mention_author=False,
        )
    if m not in ("on", "invites", "off"):
        return await ctx.reply("Use `.antilink on|invites|off|status`.", mention_author=False)
    # Normalize both enable forms to one stored mode; old `on` values remain supported.
    put(ctx.guild.id, "antilink", "invites" if m in ("on", "invites") else "off")
    label = "Discord invites only" if m in ("on", "invites") else "disabled"
    await ctx.reply(f"Anti-link **{label}**. Ordinary website links are allowed.", mention_author=False)


@bot.command(name="antiraid")
@commands.guild_only()
async def vid_antiraid(ctx: commands.Context, state: str):
    if not manager(ctx.guild, ctx.author):
        return await ctx.reply("Owner or manager only.", mention_author=False)
    s = state.lower()
    if s not in ("on", "off"):
        return await ctx.reply("Use `.antiraid on|off`.", mention_author=False)
    put(ctx.guild.id, "raid_watch", "1" if s == "on" else "0")
    await ctx.reply(f"Anti-raid **{s}**.", mention_author=False)


@bot.command(name="raidmode")
@commands.guild_only()
async def vid_raidmode(ctx: commands.Context, state: str, duration: str = "10m"):
    if not manager(ctx.guild, ctx.author):
        return await ctx.reply("Owner or manager only.", mention_author=False)
    s = state.lower()
    if s == "off":
        put(ctx.guild.id, "raid_mode_until", "0")
        return await ctx.reply("Raid mode **off**.", mention_author=False)
    if s != "on":
        return await ctx.reply("Use `.raidmode on [10m] | off`.", mention_author=False)
    m = re.fullmatch(r"(\d+)m", duration.strip().lower())
    mins = max(1, min(int(m.group(1)), 1440)) if m else 10
    put(ctx.guild.id, "raid_mode_until", str(time.time() + mins * 60))
    await ctx.reply(f"Raid mode **on** for `{mins}m`.", mention_author=False)


@bot.command(name="whitelist")
@commands.guild_only()
async def vid_whitelist(ctx: commands.Context, action: str, target: typing.Union[discord.Member, discord.Role] = None):
    if not manager(ctx.guild, ctx.author):
        return await ctx.reply("Owner or manager only.", mention_author=False)
    act = action.lower()
    if act == "list":
        rows = db.execute("SELECT target_id, kind FROM security_whitelist WHERE g=?", (ctx.guild.id,)).fetchall()
        return await ctx.reply("\n".join(f"`{k}`: <@{tid}>" if k == "user" else f"`{k}`: <@&{tid}>" for tid, k in rows) or "Whitelist is empty.", mention_author=False)
    if not target:
        return await ctx.reply("Specify a `@user` or `@role`.", mention_author=False)
    kind = "role" if isinstance(target, discord.Role) else "user"
    with db:
        if act == "add":
            db.execute("INSERT OR REPLACE INTO security_whitelist VALUES(?,?,?)", (ctx.guild.id, target.id, kind))
            if kind == "user":
                db.execute("INSERT OR IGNORE INTO trusted VALUES(?,?)", (ctx.guild.id, target.id))
            invalidate_trust_cache(ctx.guild.id)
            await ctx.reply(f"Whitelisted {target.mention}.", mention_author=False)
        elif act == "remove":
            db.execute("DELETE FROM security_whitelist WHERE g=? AND target_id=?", (ctx.guild.id, target.id))
            if kind == "user":
                db.execute("DELETE FROM trusted WHERE g=? AND u=?", (ctx.guild.id, target.id))
            invalidate_trust_cache(ctx.guild.id)
            await ctx.reply(f"Removed {target.mention} from whitelist.", mention_author=False)
        else:
            await ctx.reply("Use `.whitelist add|remove|list [@user|@role]`.", mention_author=False)


@bot.command(name="claim")
@commands.guild_only()
async def vid_claim(ctx: commands.Context):
    if not _is_ticket_channel(ctx.channel) or not staff_access(ctx):
        return await ctx.reply("Staff ticket command only.", mention_author=False)
    with db:
        cur = db.execute("INSERT OR IGNORE INTO claims VALUES(?,?,?)", (ctx.guild.id, ctx.channel.id, ctx.author.id))
    await ctx.reply("Ticket claimed." if cur.rowcount else "Already claimed.", mention_author=False)


@bot.command(name="unclaim")
@commands.guild_only()
async def vid_unclaim(ctx: commands.Context):
    if not _is_ticket_channel(ctx.channel) or not staff_access(ctx):
        return await ctx.reply("Staff ticket command only.", mention_author=False)
    with db:
        cur = db.execute("DELETE FROM claims WHERE g=? AND c=?", (ctx.guild.id, ctx.channel.id))
    await ctx.reply("Ticket unclaimed." if cur.rowcount else "Not claimed.", mention_author=False)


@bot.command(name="add")
@commands.guild_only()
@commands.has_permissions(manage_channels=True)
async def vid_ticket_add(ctx: commands.Context, member: discord.Member):
    if not _is_ticket_channel(ctx.channel):
        return await ctx.reply("Use inside a ticket channel.", mention_author=False)
    await ctx.channel.set_permissions(member, view_channel=True, send_messages=True, read_message_history=True)
    await ctx.reply(f"Added {member.mention} to this ticket.", mention_author=False)


@bot.command(name="remove")
@commands.guild_only()
@commands.has_permissions(manage_channels=True)
async def vid_ticket_remove(ctx: commands.Context, member: discord.Member):
    if not _is_ticket_channel(ctx.channel):
        return await ctx.reply("Use inside a ticket channel.", mention_author=False)
    await ctx.channel.set_permissions(member, overwrite=None)
    await ctx.reply(f"Removed {member.mention} from this ticket.", mention_author=False)


@bot.command(name="rename")
@commands.guild_only()
@commands.has_permissions(manage_channels=True)
async def vid_ticket_rename(ctx: commands.Context, *, new_name: str):
    if not _is_ticket_channel(ctx.channel):
        return await ctx.reply("Use inside a ticket channel.", mention_author=False)
    clean = re.sub(r"[^a-z0-9-]+", "-", new_name.lower()).strip("-")[:80]
    if not clean:
        return await ctx.reply("Invalid channel name.", mention_author=False)
    await ctx.channel.edit(name=clean, reason=f"Renamed by {ctx.author.id}")
    await ctx.reply(f"Renamed to `#{clean}`.", mention_author=False)


@bot.command(name="start")
@commands.guild_only()
@commands.has_permissions(manage_guild=True)
async def vid_giveaway_start(ctx: commands.Context, winners: int, *, prize: str):
    winners = max(1, min(winners, 20))
    msg = await ctx.send(embed=embed("🎉 GIVEAWAY", f"**Prize:** {prize}\n**Winners:** {winners}\nReact with 🎉 to enter!"))
    await msg.add_reaction("🎉")
    with db:
        db.execute("INSERT OR REPLACE INTO giveaways VALUES(?,?,?,?,?,0)", (msg.id, ctx.guild.id, ctx.channel.id, winners, prize[:300]))


@bot.command(name="gend")
@commands.guild_only()
@commands.has_permissions(manage_guild=True)
async def vid_giveaway_end(ctx: commands.Context, message_id: int):
    row = db.execute("SELECT channel_id, winners, prize FROM giveaways WHERE message_id=? AND g=?", (message_id, ctx.guild.id)).fetchone()
    if not row:
        return await ctx.reply("Giveaway not found.", mention_author=False)
    ch = ctx.guild.get_channel(row[0])
    if not isinstance(ch, discord.TextChannel):
        return await ctx.reply("Channel missing.", mention_author=False)
    msg = await ch.fetch_message(message_id)
    reaction = next((r for r in msg.reactions if str(r.emoji) == "🎉"), None)
    users = [u async for u in reaction.users() if not u.bot] if reaction else []
    chosen = random.sample(users, min(len(users), row[1])) if users else []
    with db:
        db.execute("UPDATE giveaways SET ended=1 WHERE message_id=?", (message_id,))
    winners_txt = ", ".join(u.mention for u in chosen) if chosen else "No valid entries."
    await ch.send(f"🎉 Giveaway ended for **{row[2]}**! Winners: {winners_txt}", allowed_mentions=discord.AllowedMentions(users=chosen))


@bot.command(name="greroll")
@commands.guild_only()
@commands.has_permissions(manage_guild=True)
async def vid_giveaway_reroll(ctx: commands.Context, message_id: int):
    await vid_giveaway_end(ctx, message_id)


@bot.command(name="8ball")
async def vid_8ball(ctx: commands.Context, *, question: str):
    answers = ["It is certain.", "Without a doubt.", "Ask again later.", "Don't count on it.", "Very likely.", "My reply is no."]
    await ctx.reply(f"🎱 **{question[:200]}**\n{random.choice(answers)}", mention_author=False)


@bot.command(name="infocards")
@commands.guild_only()
async def vid_infocards(ctx: commands.Context):
    if not manager(ctx.guild, ctx.author):
        return await ctx.reply("Owner or manager only.", mention_author=False)
    await ctx.send(view=card(txt(f"## ℹ️ {brand(ctx.guild)} Info"), sep(), txt("Check announcements, rules, and open a ticket to apply.")))


@bot.command(name="reqcards")
@commands.guild_only()
async def vid_reqcards(ctx: commands.Context):
    if not manager(ctx.guild, ctx.author):
        return await ctx.reply("Owner or manager only.", mention_author=False)
    await ctx.send(view=requirements_panel(ctx.guild))


@bot.command(name="guidelines")
@commands.guild_only()
async def vid_guidelines(ctx: commands.Context):
    if not manager(ctx.guild, ctx.author):
        return await ctx.reply("Owner or manager only.", mention_author=False)
    await ctx.send(embed=embed("SERVER GUIDELINES", "1. Respect all members and staff.\n2. No spam, slurs, or invite links.\n3. Keep tickets on-topic."))


@bot.command(name="testwelcome")
@commands.guild_only()
async def vid_testwelcome(ctx: commands.Context, member: discord.Member = None):
    if not manager(ctx.guild, ctx.author):
        return await ctx.reply("Owner or manager only.", mention_author=False)
    target = member or ctx.author
    await ctx.reply(
        content=target.mention,
        embed=build_welcome_embed(target),
        allowed_mentions=discord.AllowedMentions(users=[target], roles=False, everyone=False),
        mention_author=False,
    )


@bot.command(name="set")
@commands.guild_only()
async def vid_set(ctx: commands.Context, key: str, value: str):
    if not manager(ctx.guild, ctx.author):
        return await ctx.reply("Owner or manager only.", mention_author=False)
    k = key.lower()
    if k not in _SET_KEYS:
        return await ctx.reply(f"Keys: {', '.join(sorted(_SET_KEYS))}", mention_author=False)
    cleaned = re.sub(r"[<#@&>]", "", value).strip()
    put(ctx.guild.id, _SET_KEYS[k], cleaned)
    await ctx.reply(f"Saved `{k}` = `{cleaned}`.", mention_author=False)


@bot.command(name="settings")
@commands.guild_only()
async def vid_settings(ctx: commands.Context):
    if not manager(ctx.guild, ctx.author):
        return await ctx.reply("Owner or manager only.", mention_author=False)
    lines = [f"`{k}`: `{get(ctx.guild.id, v, 'unset')}`" for k, v in _SET_KEYS.items()]
    await ctx.reply(embed=embed("SYL SETTINGS", "\n".join(lines)), mention_author=False)


@bot.command(name="cleanup")
@commands.guild_only()
async def vid_cleanup(ctx: commands.Context):
    if not manager(ctx.guild, ctx.author):
        return await ctx.reply("Owner or manager only.", mention_author=False)
    with db:
        db.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    await ctx.reply("Database checkpointed and cleaned.", mention_author=False)


# ---------------------------------------------------------------------------
# Security Slash Group & 1-Strike Bot-Add Neutralization
# ---------------------------------------------------------------------------
security_group = app_commands.Group(name="security", description="Advanced server protection", guild_only=True)
bot.tree.add_command(security_group)
locks: dict[int, asyncio.Lock] = defaultdict(asyncio.Lock)
# Weighted anti-nuke engine. Audit events are scored by impact rather than
# treating harmless setup actions and destructive actions as equivalent.
WATCH_WEIGHTS = {
    "channel_delete": 5, "role_delete": 5, "webhook_delete": 4,
    "guild_update": 4, "integration_delete": 4,
    "role_update": 4, "member_role_update": 3, "webhook_create": 3,
    "webhook_update": 3, "overwrite_create": 3, "overwrite_update": 3,
    "overwrite_delete": 3, "ban": 2, "kick": 2, "bot_add": 2,
    "channel_update": 2, "integration_create": 2, "integration_update": 2,
    "emoji_delete": 2, "sticker_delete": 2, "soundboard_sound_delete": 2,
    "channel_create": 1, "role_create": 1, "emoji_create": 1,
    "sticker_create": 1, "prune": 1,
}
WATCH = set(WATCH_WEIGHTS)
# Higher levels react to fewer weighted points.
LIMITS = {1: 12, 2: 9, 3: 6, 4: 4}
SECURITY_WINDOW = 25
AUDIT_LOOKBACK = 90
ACTOR_RESPONSE_COOLDOWN = 90
_ACTOR_RESPONSE_AT: dict[tuple[int, int], float] = {}
DANGEROUS_MASK = discord.Permissions(
    administrator=True, manage_guild=True, manage_roles=True,
    manage_channels=True, ban_members=True, kick_members=True,
    manage_webhooks=True, manage_messages=True, mention_everyone=True,
    manage_events=True, manage_expressions=True, manage_nicknames=True,
    moderate_members=True, manage_threads=True,
).value


async def contain(g: discord.Guild, u: int) -> str:
    try:
        m = g.get_member(u) or await g.fetch_member(u)
        if m.id == g.owner_id or (g.me and m.top_role >= g.me.top_role):
            return "Blocked by role hierarchy"
        dangerous = ("administrator", "manage_guild", "manage_channels", "manage_roles", "ban_members", "kick_members", "manage_webhooks", "manage_messages", "mention_everyone")
        roles = [r for r in m.roles if not r.is_default() and any(getattr(r.permissions, p) for p in dangerous)]
        removable = [r for r in roles if not r.managed and g.me and r < g.me.top_role]
        if removable:
            with db:
                db.execute("INSERT INTO containment(g,u,roles,ts) VALUES(?,?,?,?)", (g.id, u, json.dumps([r.id for r in removable]), time.time()))
            await m.remove_roles(*removable, reason="Anti-nuke: emergency permission containment", atomic=True)
        return f"Removed {len(removable)} privileged roles"
    except discord.HTTPException as e:
        return f"Containment failed: HTTP {e.status}"


async def ban_security_actor(g: discord.Guild, u: int, reason: str) -> str:
    if u in ({g.owner_id, *MANAGER_IDS, getattr(bot.user, "id", 0)}):
        return "Skipped: protected actor"
    try:
        await contain(g, u)
        await g.ban(discord.Object(id=u), reason=reason[:500], delete_message_seconds=0)
        return "Roles stripped & banned"
    except discord.Forbidden:
        return "Ban failed: hierarchy/perms"
    except discord.HTTPException as e:
        return f"Ban failed: HTTP {e.status}"


async def kick_security_actor(g: discord.Guild, u: int) -> str:
    try:
        if await trusted(g, u):
            return "Skipped: trusted actor"
        me = g.me
        if not me or not me.guild_permissions.kick_members:
            return "Kick blocked: missing Kick Members"
        m = await g.fetch_member(u)
        if m.id in (g.owner_id, me.id) or m.top_role >= me.top_role:
            return "Kick blocked: hierarchy"
        await m.kick(reason="syl anti-nuke threshold reached")
        return "Kicked from server"
    except discord.NotFound:
        return "Actor no longer in server"
    except discord.HTTPException as e:
        return f"Kick failed: HTTP {e.status}"


def _audit_event_is_high_risk(entry: discord.AuditLogEntry) -> bool:
    action = entry.action.name
    if action == "role_update":
        before = getattr(entry.before, "permissions", None)
        after = getattr(entry.after, "permissions", None)
        return bool(before is not None and after is not None and (after.value & ~before.value & DANGEROUS_MASK))
    if action == "member_role_update":
        before = set(getattr(entry.before, "roles", []) or [])
        after = set(getattr(entry.after, "roles", []) or [])
        return bool(after - before)
    if action == "channel_update":
        before = getattr(entry.before, "overwrites", None)
        after = getattr(entry.after, "overwrites", None)
        if before is not None and after is not None and before != after:
            return True
    return True


@bot.event
async def on_audit_log_entry_create(entry: discord.AuditLogEntry):
    g = entry.guild
    actor_id = entry.user_id
    action = entry.action.name
    if not g or g.id != TARGET_GUILD_ID or get(g.id, "security_level", "0") == "0":
        return
    if not actor_id or action not in WATCH or (time.time() - entry.created_at.timestamp()) > AUDIT_LOOKBACK:
        return
    if actor_id == getattr(bot.user, "id", 0) or await trusted(g, actor_id):
        return
    if not _audit_event_is_high_risk(entry):
        return

    async with locks[g.id]:
        if db.execute("SELECT 1 FROM incidents WHERE e=?", (entry.id,)).fetchone():
            return
        now = time.time()
        event_time = entry.created_at.timestamp()
        weight = WATCH_WEIGHTS.get(action, 1)
        with db:
            db.execute("INSERT INTO incidents VALUES(?,?,?,?,?,?)",
                       (g.id, entry.id, actor_id, action, event_time, f"Observed:{weight}"))
        rows = db.execute(
            "SELECT action, result FROM incidents WHERE g=? AND u=? AND ts>=? AND ts<=?",
            (g.id, actor_id, now - SECURITY_WINDOW, now + 5),
        ).fetchall()
        score = sum(WATCH_WEIGHTS.get(a, 1) for a, result in rows if str(result).startswith("Observed"))
        level = max(1, min(4, int(get(g.id, "security_level", "3"))))
        threshold = LIMITS[level]
        mode = get(g.id, "security_mode", "contain")
        incident_text = (
            f"Actor ID: `{actor_id}`\nAction: `{action}`\n"
            f"Risk points: **{score}/{threshold}**\nWindow: **{SECURITY_WINDOW}s**\nResponse: `{mode}`"
        )
        if score < threshold:
            await security_notice(g, "🛡️ SECURITY | Suspicious activity", incident_text)
            return

        actor_key = (g.id, actor_id)
        last_response = _ACTOR_RESPONSE_AT.get(actor_key, 0.0)
        if now - last_response < ACTOR_RESPONSE_COOLDOWN:
            return
        _ACTOR_RESPONSE_AT[actor_key] = now

        result = "Threshold reached; monitor-only mode."
        if mode == "contain":
            result = await contain(g, actor_id)
        elif mode == "kick":
            result = await kick_security_actor(g, actor_id)
        elif mode == "ban":
            result = await ban_security_actor(g, actor_id, f"Anti-nuke risk score {score} ({action})")
        with db:
            db.execute("UPDATE incidents SET result=? WHERE g=? AND e=?",
                       (f"TRIGGERED:{result}", g.id, entry.id))
        await security_notice(g, "🚨 SECURITY | Anti-nuke response",
                              incident_text + f"\nResult: **{result}**")


@security_group.command(name="trust", description="Add or remove a trusted administrator")
async def security_trust(i: discord.Interaction, member: discord.Member, enabled: bool):
    if not await owner(i):
        return
    with db:
        if enabled:
            db.execute("INSERT OR IGNORE INTO trusted VALUES(?,?)", (i.guild.id, member.id))
        else:
            db.execute("DELETE FROM trusted WHERE g=? AND u=?", (i.guild.id, member.id))
    invalidate_trust_cache(i.guild.id)
    await i.response.send_message("Trusted list updated.", ephemeral=True)


@security_group.command(name="configure", description="Set protection level and response mode")
@app_commands.choices(mode=[
    app_commands.Choice(name="Monitor only", value="monitor"),
    app_commands.Choice(name="Remove dangerous roles", value="contain"),
    app_commands.Choice(name="Kick offending member", value="kick"),
    app_commands.Choice(name="Strip roles & ban", value="ban"),
])
async def security_config(i: discord.Interaction, level: app_commands.Range[int, 0, 4], mode: str = "monitor"):
    if not await owner(i):
        return
    put(i.guild.id, "security_level", level)
    put(i.guild.id, "security_mode", mode)
    await i.response.send_message(f"Security updated: level {level}, mode {mode}.", ephemeral=True)


@security_group.command(name="incidents", description="View recent anti-nuke incidents")
async def security_incidents(i: discord.Interaction):
    if not await owner(i):
        return
    rows = db.execute(
        "SELECT u, action, ts, result FROM incidents WHERE g=? ORDER BY ts DESC LIMIT 12",
        (i.guild.id,),
    ).fetchall()
    if not rows:
        return await i.response.send_message("No security incidents recorded.", ephemeral=True)
    lines = [f"• <t:{int(ts)}:R> — `{action}` by `{u}` — {str(result)[:90]}" for u, action, ts, result in rows]
    await i.response.send_message(embed=embed("SECURITY | RECENT INCIDENTS", "\n".join(lines)), ephemeral=True)


@security_group.command(name="allowbot", description="Approve a bot ID before it joins")
async def security_allowbot(i: discord.Interaction, bot_id: str):
    if not await owner(i):
        return
    if not bot_id.isdecimal() or not 15 <= len(bot_id) <= 20:
        return await i.response.send_message("Enter a valid Discord bot ID.", ephemeral=True)
    with db:
        db.execute("INSERT OR IGNORE INTO allowed_bots VALUES(?,?)", (i.guild.id, int(bot_id)))
    await i.response.send_message(f"Bot `{bot_id}` is now approved.", ephemeral=True)


@security_group.command(name="status", description="Check protection and bot permissions")
async def security_status(i: discord.Interaction):
    if not await owner(i):
        return
    g = i.guild
    p = g.me.guild_permissions
    checks = "\n".join(f"{name}: {'OK' if getattr(p, name) else 'MISSING'}" for name in ("view_audit_log", "manage_roles", "manage_channels", "manage_messages", "kick_members", "ban_members", "manage_webhooks", "moderate_members"))
    await i.response.send_message(embed=embed("SECURITY | STATUS", f"Level: {get(g.id, 'security_level')}\nMode: {get(g.id, 'security_mode', 'monitor')}\nBot-add 1-strike ban: {get(g.id, 'bot_add_ban', '1')}\n{checks}"), ephemeral=True)


# ---------------------------------------------------------------------------
# Single-Pass Message Pipeline
# ---------------------------------------------------------------------------
recent: dict[tuple[int, int], deque] = defaultdict(deque)
recent_content: dict[tuple[int, int], deque] = defaultdict(deque)
last_xp: dict[tuple[int, int], float] = {}
join_bursts: dict[int, deque] = defaultdict(deque)

# Match actual Discord invite URLs only. Ordinary websites are never blocked by
# the anti-link setting. Supports discord.gg, discord.com/invite and the legacy
# discordapp.com/invite host, with or without an https:// prefix.
DISCORD_INVITE_RE = re.compile(
    r"(?i)(?<![a-z0-9.-])(?:https?://)?(?:www\.)?(?:discord\.gg|discord\.com/invite|discordapp\.com/invite)/[a-z0-9-]+"
)


@bot.event
async def on_message(m: discord.Message):
    if not m.guild or m.guild.id != TARGET_GUILD_ID or m.author.bot:
        return
    g_id, u_id = m.guild.id, m.author.id
    key = (g_id, u_id)
    now = time.monotonic()

    if not m.author.guild_permissions.manage_messages:
        automod_enabled = get(g_id, "automod", "0") == "1"
        antilink = get(g_id, "antilink", "off").lower()
        # Treat the old `on` value and the explicit `invites` value identically.
        # Anti-link is deliberately invite-only: normal URLs are always allowed.
        invite_filter_enabled = antilink in ("on", "invites")
        raid_until = float(get(g_id, "raid_mode_until", "0") or 0)
        raid_mode_active = raid_until > time.time()
        if (automod_enabled or invite_filter_enabled or raid_mode_active) and not await trusted(m.guild, u_id):
            q = recent[key]
            if automod_enabled or raid_mode_active:
                q.append(now)
                while q and now - q[0] > 5:
                    q.popleft()

            content = re.sub(r"\s+", " ", m.content.casefold()).strip()
            content_q = recent_content[key]
            if content and (automod_enabled or raid_mode_active):
                content_q.append((now, content[:500]))
                while content_q and now - content_q[0][0] > 12:
                    content_q.popleft()
            repeated_count = sum(1 for _, previous in content_q if content and previous == content[:500])

            has_invite = bool(DISCORD_INVITE_RE.search(m.content))
            spam_hit = automod_enabled and (len(q) > 5 or repeated_count >= 3)
            raid_spam_hit = raid_mode_active and (len(q) > 3 or repeated_count >= 3)
            mention_hit = (automod_enabled or raid_mode_active) and (
                len(m.mentions) > 5 or len(m.role_mentions) > 3 or m.mention_everyone
            )
            invite_hit = has_invite and (invite_filter_enabled or raid_mode_active)
            if spam_hit or raid_spam_hit or mention_hit or invite_hit:
                reason = "Discord invite" if invite_hit else (
                    "mention flood" if mention_hit else "repeated-message/rate filter"
                )
                try:
                    await m.delete()
                    await log(m.guild, "Automod | Message blocked", f"User `{u_id}` | Reason: **{reason}**")
                except discord.Forbidden:
                    logger.warning("Cannot delete filtered message in guild %s channel %s", g_id, m.channel.id)
                return
    if not m.content.startswith((".afk", "!afk")):
        if key in _AFK_CACHE:
            _AFK_CACHE.pop(key, None)
            with db:
                db.execute("DELETE FROM afk WHERE g=? AND u=?", key)
            await m.reply(view=card(txt("Welcome back! Your AFK status has been removed.")), mention_author=False)
        for member in m.mentions[:3]:
            reason = _AFK_CACHE.get((g_id, member.id))
            if reason:
                await m.reply(view=card(txt(f"🌙 {member.mention} is AFK: {reason}")), mention_author=False)

    faq_map = _FAQ_CACHE.get(g_id)
    if faq_map:
        ans = faq_map.get(m.content.strip().casefold())
        if ans:
            await m.reply(ans, mention_author=False, allowed_mentions=discord.AllowedMentions.none())

    if _is_ticket_channel(m.channel):
        meta = db.execute("SELECT u, opened FROM ticket_meta WHERE g=? AND c=?", (g_id, m.channel.id)).fetchone()
        if meta:
            if u_id == meta[0]:
                with db:
                    db.execute(
                        "UPDATE ticket_workflow SET state='Waiting for staff', updated=? WHERE g=? AND c=? AND state='Waiting for member'",
                        (time.time(), g_id, m.channel.id),
                    )
            elif staff_access(m):
                with db:
                    db.execute(
                        "INSERT OR IGNORE INTO ticket_response VALUES(?,?,?,?)",
                        (g_id, m.channel.id, u_id, max(0.0, time.time() - meta[1])),
                    )

    if now - last_xp.get(key, -100.0) > 60:
        last_xp[key] = now
        queue_xp(g_id, u_id, 10)

    await bot.process_commands(m)


# ---------------------------------------------------------------------------
# Background Tasks & Lifecycle
# ---------------------------------------------------------------------------
@tasks.loop(seconds=45)
async def audit_reconcile():
    g = bot.get_guild(TARGET_GUILD_ID)
    if not g or get(g.id, "security_level") == "0" or not g.me or not g.me.guild_permissions.view_audit_log:
        return
    try:
        entries = [e async for e in g.audit_logs(limit=50, after=discord.utils.utcnow() - datetime.timedelta(seconds=AUDIT_LOOKBACK))]
        for e in reversed(entries):
            await on_audit_log_entry_create(e)
    except discord.HTTPException:
        logger.warning("Audit reconciliation failed for %s", g.id)


@tasks.loop(seconds=15)
async def xp_flusher():
    await flush_xp_buffer()


@tasks.loop(minutes=10)
async def maintenance():
    now = time.monotonic()
    for k in [k for k, ts in last_xp.items() if now - ts > 600]:
        last_xp.pop(k, None)
    for k in [k for k, q in recent.items() if not q or now - q[-1] > 60]:
        recent.pop(k, None)
    for k in [k for k, q in recent_content.items() if not q or now - q[-1][0] > 60]:
        recent_content.pop(k, None)
    for gid in [gid for gid, q in join_bursts.items() if not q or now - q[-1] > 60]:
        join_bursts.pop(gid, None)
    with db:
        db.execute("DELETE FROM incidents WHERE ts<?", (time.time() - 30 * 86400,))


command_sync_lock = asyncio.Lock()


async def sync_guild(guild: discord.Guild):
    if guild.id != TARGET_GUILD_ID:
        return []
    async with command_sync_lock:
        # Copy registered global commands into this guild for immediate availability.
        # Never clear/sync the global tree here: doing so would delete global commands.
        bot.tree.copy_global_to(guild=guild)
        result = await bot.tree.sync(guild=guild)
        global _COMMAND_COUNT_CACHE
        _COMMAND_COUNT_CACHE = len(list(bot.tree.walk_commands()))
        return result


@bot.event
async def on_ready():
    sync_syl_state(TARGET_GUILD_ID)
    if not getattr(bot, "guild_sync_complete", False):
        guild = bot.get_guild(TARGET_GUILD_ID)
        if guild:
            try:
                await sync_guild(guild)
                bot.guild_sync_complete = True
            except Exception:
                logger.exception("Guild command sync failed for %s", guild.id)
    if not audit_reconcile.is_running():
        audit_reconcile.start()
    if not xp_flusher.is_running():
        xp_flusher.start()
    if not maintenance.is_running():
        maintenance.start()
    if not presence_refresher.is_running():
        presence_refresher.start()
    if not voice_presence_guard.is_running():
        voice_presence_guard.start()
    await maintain_voice_presence()
    logger.info("syl online as %s | Powered by yas", bot.user)


@bot.tree.error
async def on_app_command_error(i: discord.Interaction, e: app_commands.AppCommandError):
    logger.error("Slash command failed: %r", e, exc_info=(type(e), e, e.__traceback__))
    if isinstance(e, app_commands.MissingPermissions):
        msg = "You are missing the required permission(s): " + ", ".join(e.missing_permissions)
    elif (getattr(app_commands, "BotMissingPermissions", None) is not None
          and isinstance(e, app_commands.BotMissingPermissions)):
        msg = "I am missing the required permission(s): " + ", ".join(e.missing_permissions)
    elif isinstance(e, app_commands.CommandOnCooldown):
        msg = f"Try again in {e.retry_after:.1f} seconds."
    elif isinstance(e, app_commands.CheckFailure):
        msg = "You are not allowed to use this command here."
    else:
        original = getattr(e, "original", None)
        if original is not None:
            logger.error("Slash command original exception: %r", original, exc_info=(type(original), original, original.__traceback__))
        msg = "The command hit an error. Check Railway logs for the exact cause."
    try:
        if i.response.is_done():
            await i.followup.send(msg, ephemeral=True)
        else:
            await i.response.send_message(msg, ephemeral=True)
    except discord.HTTPException:
        logger.warning("Could not send slash-command error response; interaction may have expired.")


@bot.event
async def on_command_error(ctx: commands.Context, e: commands.CommandError):
    # Hybrid slash failures are handled by on_app_command_error above.
    if ctx.interaction:
        return
    if isinstance(e, commands.CommandNotFound):
        return
    if isinstance(e, commands.MissingPermissions):
        msg = "You are missing: " + ", ".join(e.missing_permissions)
    elif isinstance(e, commands.BotMissingPermissions):
        msg = "I am missing: " + ", ".join(e.missing_permissions)
    elif isinstance(e, commands.MissingRequiredArgument):
        msg = f"Missing argument: `{e.param.name}`. Use `.help {ctx.command}` for usage."
    elif isinstance(e, commands.BadArgument):
        msg = f"Invalid argument. Use `.help {ctx.command}` for usage."
    elif isinstance(e, commands.CommandOnCooldown):
        msg = f"Try again in {e.retry_after:.1f} seconds."
    elif isinstance(e, commands.CheckFailure):
        msg = "You are not allowed to use this command. Check your permissions and the bot's role."
    elif isinstance(e, commands.CommandInvokeError):
        original = e.original
        logger.error("Prefix command %s failed: %r", getattr(ctx.command, "qualified_name", "unknown"), original, exc_info=(type(original), original, original.__traceback__))
        msg = "The command hit an error. Check Railway logs for the exact cause."
    else:
        logger.error("Prefix command failed: %r", e, exc_info=(type(e), e, e.__traceback__))
        msg = "The command could not be completed. Check Railway logs."
    try:
        await ctx.reply(msg, mention_author=False, allowed_mentions=discord.AllowedMentions.none())
    except discord.HTTPException:
        logger.warning("Could not send prefix-command error response.")


# ---------------------------------------------------------------------------
# Welcome Feature — Surpass Your Limits (SYL)
# ---------------------------------------------------------------------------
def build_welcome_embed(member: discord.Member) -> discord.Embed:
    g = member.guild
    count = g.member_count or len(g.members)
    body = (
        f"{member.mention}\n"
        f"Welcome to **Surpass Your Limits**.\n\n"
        f"Thank you for joining! You are member **#{count}**.\n\n"
        f"While here, check these channels out!\n"
        f"╰ https://discord.com/channels/1477545985277165679/1581873515991273613\n"
        f"To join **SYL**, check these channels out!\n"
        f"╰ https://discord.com/channels/1477545985277165679/1584393461673496718\n"
        f"╰ https://discord.com/channels/1477545985277165679/1584393462352973897\n"
        f"╰ https://discord.com/channels/1477545985277165679/1584393463850602678\n\n"
        f"Follow all guidelines and enjoy!"
    )
    e = discord.Embed(
        title="✦ Welcome to Surpass Your Limits!",
        description=body,
        color=0x2B2D31,
    )
    if member.display_avatar:
        e.set_thumbnail(url=member.display_avatar.url)
    if SYL_BANNER_URL:
        e.set_image(url=SYL_BANNER_URL)
    e.set_footer(text="Powered by yas")
    return e


# ---------------------------------------------------------------------------
# Expanded Hybrid Command Pack (. , ! , and /) — syl
# ---------------------------------------------------------------------------
@bot.hybrid_command(name="serverinfo", description="Show server information and counts")
@commands.guild_only()
async def hybrid_serverinfo(ctx: commands.Context):
    g = ctx.guild
    body = (
        f"**Server:** {g.name} (`{g.id}`)\n"
        f"**Owner:** <@{g.owner_id}>\n"
        f"**Members:** {g.member_count or len(g.members)}\n"
        f"**Channels:** {len(g.channels)} | **Roles:** {len(g.roles)}\n"
        f"**Boosts:** {g.premium_subscription_count} (Tier {g.premium_tier})"
    )
    await ctx.reply(embed=embed("SERVER INFO", body), mention_author=False)


@bot.hybrid_command(name="userinfo", description="Show info for a member")
@commands.guild_only()
async def hybrid_userinfo(ctx: commands.Context, member: typing.Optional[discord.Member] = None):
    m = member or ctx.author
    roles = [r.mention for r in m.roles if not r.is_default()][:10]
    body = (
        f"**User:** {m} (`{m.id}`)\n"
        f"**Created:** <t:{int(m.created_at.timestamp())}:R>\n"
        f"**Joined:** <t:{int(m.joined_at.timestamp())}:R>" if m.joined_at else ""
    )
    if roles:
        body += f"\n**Roles:** {' '.join(roles)}"
    await ctx.reply(embed=embed("USER INFO", body), mention_author=False)


@bot.hybrid_command(name="avatar", description="Show a member's avatar")
@commands.guild_only()
async def hybrid_avatar(ctx: commands.Context, member: typing.Optional[discord.Member] = None):
    m = member or ctx.author
    e = embed("AVATAR", f"{m.mention}")
    e.set_image(url=m.display_avatar.url)
    await ctx.reply(embed=e, mention_author=False)


@bot.hybrid_command(name="membercount", description="Show current member count")
@commands.guild_only()
async def hybrid_membercount(ctx: commands.Context):
    g = ctx.guild
    await ctx.reply(f"👥 **{g.name}** has **{g.member_count or len(g.members)}** members.", mention_author=False)


@bot.hybrid_command(name="lockdown", description="Lock public text channels for @everyone")
@commands.guild_only()
@prefix_access(administrator=True)
async def hybrid_lockdown(ctx: commands.Context, *, reason: str = "Emergency lockdown"):
    g = ctx.guild
    locked = 0
    with db:
        for ch in g.text_channels:
            ow = ch.overwrites_for(g.default_role)
            if ow.send_messages is False:
                continue
            prev = 1 if ow.send_messages is True else 0
            db.execute("INSERT OR REPLACE INTO guild_lockdown VALUES(?,?,?)", (g.id, ch.id, prev))
            ow.send_messages = False
            try:
                await ch.set_permissions(g.default_role, overwrite=ow, reason=reason[:300])
                locked += 1
            except discord.HTTPException:
                pass
    await ctx.reply(f"🔒 Lockdown enabled on **{locked}** channels.", mention_author=False)


@bot.hybrid_command(name="unlocklockdown", description="Restore channels after lockdown")
@commands.guild_only()
@prefix_access(administrator=True)
async def hybrid_unlocklockdown(ctx: commands.Context):
    g = ctx.guild
    rows = db.execute("SELECT c, previous FROM guild_lockdown WHERE g=?", (g.id,)).fetchall()
    restored = 0
    for cid, prev in rows:
        ch = g.get_channel(cid)
        if isinstance(ch, discord.TextChannel):
            ow = ch.overwrites_for(g.default_role)
            ow.send_messages = True if prev == 1 else None
            try:
                await ch.set_permissions(g.default_role, overwrite=ow, reason="Lockdown lifted")
                restored += 1
            except discord.HTTPException:
                pass
    with db:
        db.execute("DELETE FROM guild_lockdown WHERE g=?", (g.id,))
    await ctx.reply(f"🔓 Restored **{restored}** channels.", mention_author=False)


@bot.hybrid_command(name="nickname", description="Change or reset a member's nickname")
@commands.guild_only()
@prefix_access(manage_nicknames=True)
async def hybrid_nickname(ctx: commands.Context, member: discord.Member, *, name: str = "reset"):
    if not prefix_target_ok(ctx, member):
        return await ctx.reply("Role hierarchy prevents this.", mention_author=False)
    new_nick = None if name.lower() == "reset" else name[:32]
    await member.edit(nick=new_nick, reason=f"Nick by {ctx.author.id}")
    await ctx.reply(f"Updated nickname for {member.mention}.", mention_author=False)


@bot.hybrid_command(name="warn_user", description="Record a persistent warning")
@commands.guild_only()
@prefix_access(moderate_members=True)
async def hybrid_warn(ctx: commands.Context, member: discord.Member, *, reason: str = "No reason provided"):
    if not prefix_target_ok(ctx, member):
        return await ctx.reply("Role hierarchy prevents this.", mention_author=False)
    with db:
        cur = db.execute("INSERT INTO warnings(g,u,staff,reason,ts) VALUES(?,?,?,?,?)", (ctx.guild.id, member.id, ctx.author.id, reason[:1000], time.time()))
    await ctx.reply(f"Warning recorded: **case #{cur.lastrowid}**.", mention_author=False)


@bot.hybrid_command(name="warnings_list", description="View a member's warnings")
@commands.guild_only()
@prefix_access(moderate_members=True)
async def hybrid_warnings(ctx: commands.Context, member: discord.Member):
    rows = db.execute("SELECT id, reason, ts FROM warnings WHERE g=? AND u=? ORDER BY id DESC LIMIT 10", (ctx.guild.id, member.id)).fetchall()
    await ctx.reply(embed=embed("WARNING HISTORY", "\n".join(f"#{n}: {r[:250]} (<t:{int(t)}:R>)" for n, r, t in rows) or "No warnings."), mention_author=False)


@bot.hybrid_command(name="mute_user", description="Timeout a member (e.g. 10m, 1h)")
@commands.guild_only()
@prefix_access(moderate_members=True)
async def hybrid_mute(ctx: commands.Context, member: discord.Member, duration: str = "10m", *, reason: str = "Muted"):
    if not prefix_target_ok(ctx, member) or member.guild_permissions.administrator:
        return await ctx.reply("Cannot mute this member.", mention_author=False)
    m = re.fullmatch(r"(\d+)\s*([smhd])", duration.strip().lower())
    if not m:
        return await ctx.reply("Use a duration like `10m`, `1h`, or `30s`.", mention_author=False)
    mult = {"s": 1, "m": 60, "h": 3600, "d": 86400}[m.group(2)]
    secs = max(5, min(int(m.group(1)) * mult, 28 * 86400))
    await member.timeout(datetime.timedelta(seconds=secs), reason=reason[:400])
    await ctx.reply(f"Muted **{member}** for `{duration}`.", mention_author=False)


@bot.hybrid_command(name="unmute_user", description="Remove timeout from a member")
@commands.guild_only()
@prefix_access(moderate_members=True)
async def hybrid_unmute(ctx: commands.Context, member: discord.Member):
    if not prefix_target_ok(ctx, member):
        return await ctx.reply("Role hierarchy prevents this.", mention_author=False)
    await member.timeout(None, reason=f"Unmuted by {ctx.author.id}")
    await ctx.reply(f"Unmuted **{member}**.", mention_author=False)


@bot.hybrid_command(name="role_toggle", description="Toggle a role on a member")
@commands.guild_only()
@prefix_access(manage_roles=True)
async def hybrid_role(ctx: commands.Context, member: discord.Member, role: discord.Role):
    if role.is_default() or role.managed or role >= ctx.guild.me.top_role:
        return await ctx.reply("Cannot manage that role.", mention_author=False)
    if role in member.roles:
        await member.remove_roles(role, reason=f"Role toggled by {ctx.author.id}")
        await ctx.reply(f"Removed {role.mention} from {member.mention}.", mention_author=False)
    else:
        await member.add_roles(role, reason=f"Role toggled by {ctx.author.id}")
        await ctx.reply(f"Gave {role.mention} to {member.mention}.", mention_author=False)


@bot.hybrid_command(name="say_msg", description="Send a message as syl")
@commands.guild_only()
@prefix_access(manage_messages=True)
async def hybrid_say(ctx: commands.Context, *, text: str):
    await ctx.channel.send(text[:2000], allowed_mentions=discord.AllowedMentions.none())
    if ctx.interaction:
        await ctx.reply("Sent.", ephemeral=True)


@bot.hybrid_command(name="giveaway_start", description="Start a reaction giveaway")
@commands.guild_only()
@prefix_access(manage_guild=True)
async def hybrid_giveaway_start(ctx: commands.Context, winners: int, *, prize: str):
    winners = max(1, min(winners, 20))
    msg = await ctx.send(embed=embed("🎉 GIVEAWAY", f"**Prize:** {prize}\n**Winners:** {winners}\nReact with 🎉 to enter!"))
    await msg.add_reaction("🎉")
    with db:
        db.execute("INSERT OR REPLACE INTO giveaways VALUES(?,?,?,?,?,0)", (msg.id, ctx.guild.id, ctx.channel.id, winners, prize[:300]))
    if ctx.interaction:
        await ctx.reply("Giveaway started.", ephemeral=True)


@bot.hybrid_command(name="eightball", description="Ask the magic 8-ball")
async def hybrid_8ball(ctx: commands.Context, *, question: str):
    answers = ["It is certain.", "Without a doubt.", "Ask again later.", "Don't count on it.", "Very likely.", "My reply is no."]
    await ctx.reply(f"🎱 **{question[:200]}**\n{random.choice(answers)}", mention_author=False)


@bot.hybrid_command(name="choose", description="Pick randomly from pipe-separated options")
async def hybrid_choose(ctx: commands.Context, *, options: str):
    parts = [p.strip() for p in options.split("|") if p.strip()]
    if len(parts) < 2:
        return await ctx.reply("Separate options with `|`, e.g. `a | b | c`.", mention_author=False)
    await ctx.reply(f"🎯 I choose **{random.choice(parts)}**.", mention_author=False)


@bot.hybrid_command(name="rate", description="Rate something 0 to 10")
async def hybrid_rate(ctx: commands.Context, *, thing: str):
    await ctx.reply(f"⭐ I rate **{thing[:150]}** **{random.randint(0, 10)}/10**.", mention_author=False)


@bot.hybrid_command(name="ship", description="Compatibility check between two members")
@commands.guild_only()
async def hybrid_ship(ctx: commands.Context, first: discord.Member, second: typing.Optional[discord.Member] = None):
    second = second or ctx.author
    score = (first.id ^ second.id) % 101
    await ctx.reply(f"💘 **{first.display_name}** × **{second.display_name}** → **{score}%**", mention_author=False)


@bot.hybrid_command(name="wyr", description="Would you rather prompt")
async def hybrid_wyr(ctx: commands.Context):
    prompts = [
        "Would you rather have 0 ping forever or every game skin for free?",
        "Would you rather win every scrim by 1 round or never lose a clutch?",
    ]
    await ctx.reply(f"🤔 {random.choice(prompts)}", mention_author=False)


@bot.hybrid_command(name="topic", description="Random chat starter")
async def hybrid_topic(ctx: commands.Context):
    topics = [
        "What's the most underrated game in your library right now?",
        "Best clutch moment you've ever pulled off?",
    ]
    await ctx.reply(f"💬 {random.choice(topics)}", mention_author=False)


@bot.hybrid_command(name="coinflip", description="Flip a coin")
async def hybrid_coinflip(ctx: commands.Context):
    await ctx.reply(view=card(txt(random.choice(["Heads", "Tails"]))), mention_author=False)


@bot.hybrid_command(name="roll_dice", description="Roll dice (e.g. 2d6, 1d20)")
async def hybrid_roll(ctx: commands.Context, expr: str = "1d6"):
    m = re.fullmatch(r"(\d{1,2})d(\d{1,3})", expr.strip().lower())
    if not m:
        return await ctx.reply("Use format like `1d6` or `2d6`.", mention_author=False)
    count, sides = max(1, min(int(m.group(1)), 20)), max(2, min(int(m.group(2)), 1000))
    rolls = [random.randint(1, sides) for _ in range(count)]
    total = sum(rolls)
    detail = f" ({', '.join(map(str, rolls))})" if count > 1 else ""
    await ctx.reply(view=card(txt(f"🎲 **{total}**{detail}")), mention_author=False)


@bot.hybrid_command(name="afk_set", description="Set AFK status")
@commands.guild_only()
async def hybrid_afk(ctx: commands.Context, *, reason: str = "Away"):
    r = reason[:200]
    _AFK_CACHE[(ctx.guild.id, ctx.author.id)] = r
    with db:
        db.execute("INSERT OR REPLACE INTO afk VALUES(?,?,?)", (ctx.guild.id, ctx.author.id, r))
    await ctx.reply(view=card(txt(f"🌙 {ctx.author.mention} is now AFK\n-# Send any message to come back."), txt(f"-# {brand(ctx.guild)} • AFK")), mention_author=False)


@bot.hybrid_command(name="settings_view", description="View current syl configuration")
@commands.guild_only()
async def hybrid_settings(ctx: commands.Context):
    if not manager(ctx.guild, ctx.author):
        return await ctx.reply("Owner or manager only.", mention_author=False)
    lines = [f"`{k}`: `{get(ctx.guild.id, v, 'unset')}`" for k, v in _SET_KEYS.items()]
    await ctx.reply(embed=embed("SYL SETTINGS", "\n".join(lines)), mention_author=False)


@bot.hybrid_command(name="testwelcome_card", description="Preview the Surpass Your Limits welcome embed")
@commands.guild_only()
async def hybrid_testwelcome(ctx: commands.Context, member: typing.Optional[discord.Member] = None):
    if not manager(ctx.guild, ctx.author):
        return await ctx.reply("Owner or manager only.", mention_author=False)
    target = member or ctx.author
    await ctx.reply(
        content=target.mention,
        embed=build_welcome_embed(target),
        allowed_mentions=discord.AllowedMentions(users=[target], roles=False, everyone=False),
        mention_author=False,
    )


for command in bot.tree.get_commands():
    command.guild_only = True


# ---------------------------------------------------------------------------
# Comprehensive Event Logging & 1-Strike Bot-Add Guard — syl
# ---------------------------------------------------------------------------
_LOG_DEDUP: dict[tuple[str, int], float] = {}


def _log_embed(title: str, fields: list[tuple[str, str, bool]], color: int = 0x2B2D31, footer_prefix: str = "Powered by yas") -> discord.Embed:
    e = discord.Embed(title=title[:256], color=color, timestamp=discord.utils.utcnow())
    for name, value, inline in fields[:20]:
        e.add_field(name=name[:256], value=str(value)[:1024] or "-", inline=inline)
    e.set_footer(text=footer_prefix)
    return e


async def emit_log(g: discord.Guild | None, title: str, fields: list[tuple[str, str, bool]], *, color: int = 0x2B2D31, dedup_key: tuple[str, int] | None = None) -> None:
    if not g or g.id != TARGET_GUILD_ID:
        return
    now = time.monotonic()
    if dedup_key is not None:
        prev = _LOG_DEDUP.get(dedup_key)
        if prev and now - prev < 3.0:
            return
        _LOG_DEDUP[dedup_key] = now
        if len(_LOG_DEDUP) > 2000:
            for k in [k for k, ts in _LOG_DEDUP.items() if now - ts > 60]:
                _LOG_DEDUP.pop(k, None)
    try:
        log_id = int(get(g.id, "logs", "0") or 0)
        ch = g.get_channel(log_id)
        if not isinstance(ch, discord.TextChannel):
            return
        perms = ch.permissions_for(g.me) if g.me else None
        if not perms or not perms.view_channel or not perms.send_messages or not perms.embed_links:
            return
        await ch.send(
            embed=_log_embed(title, fields, color=color, footer_prefix=f"{brand(g)} • Powered by yas"),
            allowed_mentions=discord.AllowedMentions.none(),
        )
    except discord.HTTPException:
        logger.warning("Failed to emit log '%s' in guild %s", title, g.id)


@bot.event
async def on_member_join(member: discord.Member):
    if not member.guild or member.guild.id != TARGET_GUILD_ID:
        return
    g = member.guild

    # 1-strike bot-add protection: ban unauthorized bot + strip inviter roles + ban inviter
    if member.bot and get(g.id, "security_level", "0") != "0" and get(g.id, "bot_add_ban", "1") == "1":
        async with locks[g.id]:
            if not is_bot_allowed(g.id, member.id):
                inviter_id = None
                await asyncio.sleep(0.45)
                if g.me and g.me.guild_permissions.view_audit_log:
                    try:
                        async for entry in g.audit_logs(limit=6, action=discord.AuditLogAction.bot_add):
                            if entry.target and entry.target.id == member.id:
                                inviter_id = entry.user_id
                                break
                        if inviter_id is None:
                            async for entry in g.audit_logs(limit=3, action=discord.AuditLogAction.bot_add):
                                if (discord.utils.utcnow() - entry.created_at).total_seconds() < 15:
                                    inviter_id = entry.user_id
                                    break
                    except discord.HTTPException:
                        inviter_id = None
                try:
                    await g.ban(member, reason="Powered by yas: unauthorized bot added", delete_message_seconds=0)
                except discord.HTTPException:
                    pass
                inviter_result = "Inviter unknown"
                if inviter_id:
                    inviter_result = await ban_security_actor(g, inviter_id, f"Powered by yas: 1-strike bot add ({member.id})")
                await emit_log(
                    g,
                    "🚨 1-Strike Bot-Add Neutralized",
                    [
                        ("Bot", f"{member} (`{member.id}`)", False),
                        ("Inviter ID", str(inviter_id or "Unknown"), True),
                        ("Result", inviter_result, True),
                    ],
                    color=0xED4245,
                    dedup_key=("botadd", member.id),
                )
                return

    # Anti-raid watch: detect join surges and write a deduplicated alert.
    if get(g.id, "raid_watch", "1") == "1":
        burst = join_bursts[g.id]
        now_mono = time.monotonic()
        burst.append(now_mono)
        while burst and now_mono - burst[0] > 10:
            burst.popleft()
        if len(burst) >= 5:
            await emit_log(
                g,
                "⚠️ Anti-raid | Join surge detected",
                [
                    ("Recent joins", f"{len(burst)} members in 10 seconds", True),
                    ("Latest member", f"{member} (`{member.id}`)", False),
                    ("Action", "Alert only; no automatic member punishment", False),
                ],
                color=0xF1C40F,
                dedup_key=("raidburst", int(now_mono // 10)),
            )

    # Welcome embed
    ch_id = int(get(g.id, "welcome", "0") or 0)
    ch = g.get_channel(ch_id) if ch_id else None
    if isinstance(ch, discord.TextChannel):
        try:
            await ch.send(
                content=member.mention,
                embed=build_welcome_embed(member),
                allowed_mentions=discord.AllowedMentions(users=[member], roles=False, everyone=False),
            )
        except discord.HTTPException:
            logger.warning("Failed to send welcome message for member %s", member.id)
    # Log join
    age_days = max(0, (discord.utils.utcnow() - member.created_at).days)
    count = g.member_count or len(g.members)
    await emit_log(
        g,
        "➡️ Member joined",
        [
            ("User", f"{member.mention} (`{member.id}`)", False),
            ("Member #", str(count), True),
            ("Account Age", f"{age_days}d", True),
        ],
        color=0x3BA55D,
        dedup_key=("join", member.id),
    )


@bot.event
async def on_member_remove(member: discord.Member):
    if not member.guild or member.guild.id != TARGET_GUILD_ID:
        return
    roles = [r.mention for r in member.roles if not r.is_default()][:10]
    await emit_log(
        member.guild,
        "⬅️ Member left",
        [
            ("User", f"{member} (`{member.id}`)", False),
            ("Roles", " ".join(roles) if roles else "None", False),
        ],
        color=0xED4245,
        dedup_key=("leave", member.id),
    )


@bot.event
async def on_member_update(before: discord.Member, after: discord.Member):
    if not after.guild or after.guild.id != TARGET_GUILD_ID:
        return
    g = after.guild
    if before.roles != after.roles:
        added = [r for r in after.roles if r not in before.roles and not r.is_default()]
        removed = [r for r in before.roles if r not in after.roles and not r.is_default()]
        if added or removed:
            actor_txt = "Unknown"
            dangerous_hit = False
            if g.me and g.me.guild_permissions.view_audit_log:
                try:
                    async for entry in g.audit_logs(limit=4, action=discord.AuditLogAction.member_role_update):
                        if entry.target and entry.target.id == after.id and (discord.utils.utcnow() - entry.created_at).total_seconds() < 8:
                            actor_txt = f"{entry.user} (`{entry.user.id}`)" if entry.user else "Unknown"
                            break
                except discord.HTTPException:
                    pass
            for r in added:
                if r.permissions.administrator or r.permissions.manage_guild or r.permissions.ban_members or r.permissions.manage_roles:
                    dangerous_hit = True
            fields = [("By", actor_txt, False), ("Target", f"{after.mention} (`{after.id}`)", False)]
            if added:
                fields.append(("Added", " ".join(r.mention for r in added), False))
            if removed:
                fields.append(("Removed", " ".join(r.mention for r in removed), False))
            title = "⚠️ Dangerous role given" if dangerous_hit else "🔹 Member roles updated"
            color = 0xFEE75C if dangerous_hit else 0x5865F2
            await emit_log(g, title, fields, color=color, dedup_key=("roles", after.id))
    if before.nick != after.nick:
        await emit_log(
            g,
            "✏️ Nickname changed",
            [
                ("Target", f"{after.mention} (`{after.id}`)", False),
                ("Before", before.nick or "(none)", True),
                ("After", after.nick or "(none)", True),
            ],
            color=0x5865F2,
            dedup_key=("nick", after.id),
        )
    if before.timed_out_until != after.timed_out_until:
        state = f"Until <t:{int(after.timed_out_until.timestamp())}:F>" if after.timed_out_until else "Cleared"
        await emit_log(
            g,
            "🔇 Timeout updated",
            [("Target", f"{after.mention} (`{after.id}`)", False), ("Status", state, False)],
            color=0xFEE75C,
            dedup_key=("timeout", after.id),
        )


@bot.event
async def on_message_delete(message: discord.Message):
    if not message.guild or message.guild.id != TARGET_GUILD_ID or message.author.bot:
        return
    fields = [
        ("Author", f"{message.author.mention} (`{message.author.id}`)", True),
        ("Channel", message.channel.mention, True),
        ("Content", message.content[:900] or "(no text)", False),
    ]
    if message.attachments:
        fields.append(("Attachments", ", ".join(a.filename for a in message.attachments[:5]), False))
    await emit_log(message.guild, "🗑️ Message deleted", fields, color=0xED4245, dedup_key=("msgdel", message.id))


@bot.event
async def on_message_edit(before: discord.Message, after: discord.Message):
    if not after.guild or after.guild.id != TARGET_GUILD_ID or after.author.bot:
        return
    if before.content == after.content:
        return
    await emit_log(
        after.guild,
        "✏️ Message edited",
        [
            ("Author", f"{after.author.mention} (`{after.author.id}`)", True),
            ("Channel", after.channel.mention, True),
            ("Before", before.content[:600] or "(empty)", False),
            ("After", after.content[:600] or "(empty)", False),
        ],
        color=0x5865F2,
        dedup_key=("msgedit", after.id),
    )


@bot.event
async def on_bulk_message_delete(messages: list[discord.Message]):
    if not messages:
        return
    g = messages[0].guild
    ch = messages[0].channel
    await emit_log(
        g,
        "🧹 Bulk messages deleted",
        [("Channel", getattr(ch, "mention", "Unknown"), True), ("Count", str(len(messages)), True)],
        color=0xED4245,
        dedup_key=("bulkdel", getattr(ch, "id", 0)),
    )


@bot.event
async def on_member_ban(guild: discord.Guild, user: discord.User):
    await emit_log(guild, "🔨 Member banned", [("User", f"{user} (`{user.id}`)", False)], color=0xED4245, dedup_key=("ban", user.id))


@bot.event
async def on_member_unban(guild: discord.Guild, user: discord.User):
    await emit_log(guild, "🔓 Member unbanned", [("User", f"{user} (`{user.id}`)", False)], color=0x3BA55D, dedup_key=("unban", user.id))


@bot.event
async def on_guild_channel_create(channel: discord.abc.GuildChannel):
    await emit_log(channel.guild, "📁 Channel created", [("Channel", f"{channel.mention} (`{channel.id}`)", True), ("Type", str(channel.type), True)], color=0x3BA55D, dedup_key=("chcreate", channel.id))


@bot.event
async def on_guild_channel_delete(channel: discord.abc.GuildChannel):
    await emit_log(channel.guild, "🗑️ Channel deleted", [("Name", f"#{channel.name} (`{channel.id}`)", True), ("Type", str(channel.type), True)], color=0xED4245, dedup_key=("chdel", channel.id))


@bot.event
async def on_guild_role_create(role: discord.Role):
    await emit_log(role.guild, "🎭 Role created", [("Role", f"{role.mention} (`{role.id}`)", False)], color=0x3BA55D, dedup_key=("rolecreate", role.id))


@bot.event
async def on_guild_role_delete(role: discord.Role):
    await emit_log(role.guild, "🗑️ Role deleted", [("Role", f"@{role.name} (`{role.id}`)", False)], color=0xED4245, dedup_key=("roledel", role.id))


@bot.event
async def on_voice_state_update(member: discord.Member, before: discord.VoiceState, after: discord.VoiceState):
    if not member.guild or member.guild.id != TARGET_GUILD_ID or member.bot:
        return
    changes = []
    if before.channel != after.channel:
        if before.channel is None and after.channel:
            changes.append(f"Joined {after.channel.mention}")
        elif before.channel and after.channel is None:
            changes.append(f"Left {before.channel.mention}")
        else:
            changes.append(f"Moved {before.channel.mention} → {after.channel.mention}")
    for attr, label in (("mute", "Server muted"), ("deaf", "Server deafened"), ("self_mute", "Self muted"), ("self_deaf", "Self deafened"), ("self_stream", "Streaming"), ("self_video", "Camera")):
        if getattr(before, attr, False) != getattr(after, attr, False):
            changes.append(f"{label}: {'on' if getattr(after, attr, False) else 'off'}")
    if changes:
        await emit_log(member.guild, "🔊 Voice state changed", [("User", f"{member.mention} (`{member.id}`)", True), ("Activity", "\n".join(changes), False)], color=0x5865F2, dedup_key=("vc", member.id))


@bot.event
async def on_guild_channel_update(before: discord.abc.GuildChannel, after: discord.abc.GuildChannel):
    if after.guild.id != TARGET_GUILD_ID:
        return
    changes = []
    if before.name != after.name:
        changes.append(f"Name: `{before.name}` → `{after.name}`")
    if getattr(before, "category_id", None) != getattr(after, "category_id", None):
        changes.append(f"Category: `{getattr(before.category, 'name', 'None')}` → `{getattr(after.category, 'name', 'None')}`")
    if isinstance(before, discord.TextChannel) and isinstance(after, discord.TextChannel):
        if before.topic != after.topic:
            changes.append("Topic changed")
        if before.slowmode_delay != after.slowmode_delay:
            changes.append(f"Slowmode: `{before.slowmode_delay}s` → `{after.slowmode_delay}s`")
    if changes:
        await emit_log(after.guild, "📝 Channel updated", [("Channel", f"{after.mention} (`{after.id}`)", False), ("Changes", "\n".join(changes), False)], dedup_key=("chupdate", after.id))


@bot.event
async def on_guild_role_update(before: discord.Role, after: discord.Role):
    if after.guild.id != TARGET_GUILD_ID:
        return
    changes = []
    if before.name != after.name:
        changes.append(f"Name: `{before.name}` → `{after.name}`")
    if before.permissions != after.permissions:
        changes.append("Permissions changed")
    if before.color != after.color:
        changes.append("Color changed")
    if before.hoist != after.hoist:
        changes.append(f"Hoisted: `{before.hoist}` → `{after.hoist}`")
    if before.mentionable != after.mentionable:
        changes.append(f"Mentionable: `{before.mentionable}` → `{after.mentionable}`")
    if changes:
        await emit_log(after.guild, "🎭 Role updated", [("Role", f"{after.mention} (`{after.id}`)", False), ("Changes", "\n".join(changes), False)], dedup_key=("roleupdate", after.id))


@bot.event
async def on_invite_create(invite: discord.Invite):
    if invite.guild and invite.guild.id == TARGET_GUILD_ID:
        await emit_log(invite.guild, "🔗 Invite created", [("Code", f"`{invite.code}`", True), ("Channel", getattr(invite.channel, "mention", "Unknown"), True), ("Inviter", str(invite.inviter or "Unknown"), False)], color=0x3BA55D, dedup_key=("invitecreate", hash(invite.code)))


@bot.event
async def on_invite_delete(invite: discord.Invite):
    if invite.guild and invite.guild.id == TARGET_GUILD_ID:
        await emit_log(invite.guild, "🔗 Invite deleted", [("Code", f"`{invite.code}`", True), ("Channel", getattr(invite.channel, "mention", "Unknown"), True)], color=0xED4245, dedup_key=("invitedelete", hash(invite.code)))


# ---------------------------------------------------------------------------
# Config Persistence & Snapshot Backup — syl
# ---------------------------------------------------------------------------
_BACKUP_PATH = os.path.join(DATA_DIR, "syl_config_backup.json")


def _export_config_snapshot(guild_id: int) -> None:
    try:
        rows = db.execute("SELECT k, v FROM config WHERE g=?", (guild_id,)).fetchall()
        data = {k: v for k, v in rows}
        os.makedirs(DATA_DIR, exist_ok=True)
        payload = {"guild_id": guild_id, "updated_at": time.time(), "config": data}
        tmp_path = _BACKUP_PATH + ".tmp"
        with open(tmp_path, "w", encoding="utf-8") as f:
            json.dump(payload, f, indent=2)
        os.replace(tmp_path, _BACKUP_PATH)
    except Exception as e:
        logger.warning("Failed to export config snapshot: %s", e)


def _restore_config_snapshot(guild_id: int) -> int:
    if not os.path.exists(_BACKUP_PATH):
        return 0
    try:
        with open(_BACKUP_PATH, "r", encoding="utf-8") as f:
            payload = json.load(f)
        cfg = payload.get("config") or payload.get("cfg") or {}
        if not isinstance(cfg, dict):
            return 0
        restored = 0
        with db:
            for k, v in cfg.items():
                cur = db.execute("SELECT v FROM config WHERE g=? AND k=?", (guild_id, k)).fetchone()
                if cur is None or (str(cur[0]).strip() in ("", "0") and str(v).strip() not in ("", "0")):
                    db.execute("INSERT OR REPLACE INTO config VALUES(?,?,?)", (guild_id, k, str(v)))
                    restored += 1
        return restored
    except Exception as e:
        logger.warning("Failed to restore config snapshot: %s", e)
        return 0


def sync_syl_state(guild_id: int = TARGET_GUILD_ID) -> None:
    try:
        with db:
            for k, v in _DEFAULTS.items():
                db.execute("INSERT OR IGNORE INTO config VALUES(?,?,?)", (guild_id, k, str(v)))
            if SYL_BANNER_URL:
                cur_banner = db.execute("SELECT v FROM config WHERE g=? AND k='banner_url'", (guild_id,)).fetchone()
                if not cur_banner or not str(cur_banner[0]).strip():
                    db.execute("INSERT OR REPLACE INTO config VALUES(?,?,?)", (guild_id, "banner_url", SYL_BANNER_URL))
        _restore_config_snapshot(guild_id)
        _CONFIG_CACHE.clear()
        _preload_caches()
        _export_config_snapshot(guild_id)
    except Exception as e:
        logger.warning("sync_syl_state error: %s", e)


@bot.hybrid_command(name="backup_config", description="Save a JSON snapshot of all syl settings")
@commands.guild_only()
async def hybrid_backup_config(ctx: commands.Context):
    if not manager(ctx.guild, ctx.author):
        return await ctx.reply("Owner or manager only.", mention_author=False)
    _export_config_snapshot(ctx.guild.id)
    await ctx.reply(f"💾 Saved config snapshot to `{_BACKUP_PATH}`.", mention_author=False)


@bot.hybrid_command(name="restore_config", description="Restore missing syl settings from JSON snapshot")
@commands.guild_only()
async def hybrid_restore_config(ctx: commands.Context):
    if not manager(ctx.guild, ctx.author):
        return await ctx.reply("Owner or manager only.", mention_author=False)
    count = _restore_config_snapshot(ctx.guild.id)
    _CONFIG_CACHE.clear()
    _preload_caches()
    await ctx.reply(f"♻️ Restored **{count}** setting(s) from snapshot.", mention_author=False)


# ---------------------------------------------------------------------------
# Guild Blueprint / Template Export & Apply — syl
# ---------------------------------------------------------------------------
_TEMPLATE_PATH = os.path.join(DATA_DIR, "syl_blueprint.json")


def _serialize_overwrites(ch: discord.abc.GuildChannel, role_index: dict[int, str]) -> list[dict]:
    out = []
    for target, ow in ch.overwrites.items():
        if isinstance(target, discord.Role):
            role_name = "@everyone" if target.is_default() else target.name
            allow, deny = ow.pair()
            out.append({
                "kind": "role",
                "role_name": role_name,
                "is_default": target.is_default(),
                "allow": allow.value,
                "deny": deny.value,
            })
    return out


def export_guild_blueprint(guild: discord.Guild) -> dict:
    roles_data = []
    role_index: dict[int, str] = {}
    for r in sorted(guild.roles, key=lambda x: x.position):
        if r.is_default() or r.managed:
            continue
        role_index[r.id] = r.name
        roles_data.append({
            "name": r.name[:100],
            "color": r.color.value,
            "hoist": r.hoist,
            "mentionable": r.mentionable,
            "permissions": r.permissions.value,
            "position": r.position,
        })

    categories_data = []
    for cat in sorted(guild.categories, key=lambda x: x.position):
        categories_data.append({
            "name": cat.name[:100],
            "position": cat.position,
            "overwrites": _serialize_overwrites(cat, role_index),
        })

    channels_data = []
    for ch in sorted(guild.channels, key=lambda x: x.position):
        if isinstance(ch, discord.CategoryChannel):
            continue
        entry = {
            "name": ch.name[:100],
            "type": str(ch.type),
            "category_name": ch.category.name if ch.category else None,
            "position": ch.position,
            "overwrites": _serialize_overwrites(ch, role_index),
        }
        if isinstance(ch, discord.TextChannel):
            entry["topic"] = (ch.topic or "")[:1024]
            entry["nsfw"] = ch.nsfw
            entry["slowmode_delay"] = ch.slowmode_delay
        elif isinstance(ch, discord.VoiceChannel):
            entry["bitrate"] = ch.bitrate
            entry["user_limit"] = ch.user_limit
        channels_data.append(entry)

    payload = {
        "source_guild_id": guild.id,
        "source_guild_name": guild.name,
        "exported_at": time.time(),
        "roles": roles_data,
        "categories": categories_data,
        "channels": channels_data,
    }
    os.makedirs(DATA_DIR, exist_ok=True)
    tmp = _TEMPLATE_PATH + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(payload, f, indent=2)
    os.replace(tmp, _TEMPLATE_PATH)
    return payload


def load_guild_blueprint() -> dict | None:
    if not os.path.exists(_TEMPLATE_PATH):
        return None
    try:
        with open(_TEMPLATE_PATH, "r", encoding="utf-8") as f:
            data = json.load(f)
        if isinstance(data, dict) and "roles" in data and "channels" in data:
            return data
    except Exception as e:
        logger.warning("Failed to load blueprint: %s", e)
    return None


def _build_overwrites(guild: discord.Guild, ow_list: list[dict], role_map: dict[str, discord.Role]) -> dict:
    overwrites = {}
    for item in ow_list or []:
        if item.get("kind") != "role":
            continue
        if item.get("is_default") or item.get("role_name") == "@everyone":
            target = guild.default_role
        else:
            target = role_map.get(item.get("role_name", ""))
        if target is None:
            continue
        allow = discord.Permissions(int(item.get("allow", 0)))
        deny = discord.Permissions(int(item.get("deny", 0)))
        overwrites[target] = discord.PermissionOverwrite.from_pair(allow, deny)
    return overwrites


async def apply_guild_blueprint(guild: discord.Guild, blueprint: dict, reason: str = "syl template apply") -> dict:
    created_roles = 0
    created_cats = 0
    created_chans = 0
    skipped = 0

    role_map: dict[str, discord.Role] = {r.name: r for r in guild.roles if not r.is_default()}
    for r_info in blueprint.get("roles", []):
        name = r_info.get("name", "").strip()
        if not name:
            continue
        if name in role_map:
            skipped += 1
            continue
        try:
            perms = discord.Permissions(int(r_info.get("permissions", 0)))
            role = await guild.create_role(
                name=name,
                color=discord.Color(int(r_info.get("color", 0))),
                hoist=bool(r_info.get("hoist", False)),
                mentionable=bool(r_info.get("mentionable", False)),
                permissions=perms,
                reason=reason[:500],
            )
            role_map[name] = role
            created_roles += 1
        except discord.HTTPException:
            skipped += 1

    cat_map: dict[str, discord.CategoryChannel] = {c.name: c for c in guild.categories}
    for c_info in blueprint.get("categories", []):
        name = c_info.get("name", "").strip()
        if not name:
            continue
        if name in cat_map:
            skipped += 1
            continue
        try:
            ow = _build_overwrites(guild, c_info.get("overwrites", []), role_map)
            cat = await guild.create_category(name=name, overwrites=ow, reason=reason[:500])
            cat_map[name] = cat
            created_cats += 1
        except discord.HTTPException:
            skipped += 1

    existing_chans = {(ch.category.name if ch.category else None, ch.name, str(ch.type)) for ch in guild.channels}
    for ch_info in blueprint.get("channels", []):
        name = ch_info.get("name", "").strip()
        ctype = ch_info.get("type", "text")
        cat_name = ch_info.get("category_name")
        if not name:
            continue
        if (cat_name, name, ctype) in existing_chans:
            skipped += 1
            continue
        parent = cat_map.get(cat_name) if cat_name else None
        ow = _build_overwrites(guild, ch_info.get("overwrites", []), role_map)
        try:
            if ctype == "voice":
                bitrate = min(int(ch_info.get("bitrate", 64000)), guild.bitrate_limit)
                await guild.create_voice_channel(
                    name=name,
                    category=parent,
                    overwrites=ow,
                    bitrate=bitrate,
                    user_limit=int(ch_info.get("user_limit", 0)),
                    reason=reason[:500],
                )
            else:
                await guild.create_text_channel(
                    name=name,
                    category=parent,
                    overwrites=ow,
                    topic=ch_info.get("topic") or None,
                    nsfw=bool(ch_info.get("nsfw", False)),
                    slowmode_delay=int(ch_info.get("slowmode_delay", 0)),
                    reason=reason[:500],
                )
            created_chans += 1
        except discord.HTTPException:
            skipped += 1

    return {
        "roles": created_roles,
        "categories": created_cats,
        "channels": created_chans,
        "skipped": skipped,
    }


@bot.hybrid_command(name="save_template", description="Save current server's roles, categories, and channels as a reusable syl template")
@commands.guild_only()
async def hybrid_save_template(ctx: commands.Context):
    if not manager(ctx.guild, ctx.author):
        return await ctx.reply("Owner or manager only.", mention_author=False)
    bp = export_guild_blueprint(ctx.guild)
    await ctx.reply(
        embed=embed(
            "TEMPLATE SAVED",
            f"Saved **{ctx.guild.name}** (`{ctx.guild.id}`) blueprint to `{_TEMPLATE_PATH}`.\n"
            f"• **Roles:** {len(bp['roles'])}\n"
            f"• **Categories:** {len(bp['categories'])}\n"
            f"• **Channels:** {len(bp['channels'])}",
        ),
        mention_author=False,
    )


@bot.hybrid_command(name="apply_template", description="Apply the saved syl roles, categories, and channels to this server")
@commands.guild_only()
async def hybrid_apply_template(ctx: commands.Context):
    if not manager(ctx.guild, ctx.author):
        return await ctx.reply("Owner or manager only.", mention_author=False)
    me = ctx.guild.me
    if not me or not (me.guild_permissions.manage_roles and me.guild_permissions.manage_channels):
        return await ctx.reply("I need **Manage Roles** and **Manage Channels** permissions here.", mention_author=False)
    bp = load_guild_blueprint()
    if not bp:
        return await ctx.reply("No saved template found yet. Run `save_template` in your main server first.", mention_author=False)
    status_msg = await ctx.reply(f"⏳ Applying template from **{bp.get('source_guild_name', 'SYL')}**...", mention_author=False)
    res = await apply_guild_blueprint(ctx.guild, bp, reason=f"syl template applied by {ctx.author.id}")
    summary = (
        f"Applied template from **{bp.get('source_guild_name', 'SYL')}**.\n"
        f"• **Roles created:** {res['roles']}\n"
        f"• **Categories created:** {res['categories']}\n"
        f"• **Channels created:** {res['channels']}\n"
        f"• **Skipped (already existed / restricted):** {res['skipped']}"
    )
    try:
        await status_msg.edit(content=None, embed=embed("TEMPLATE APPLIED", summary))
    except discord.HTTPException:
        await ctx.reply(embed=embed("TEMPLATE APPLIED", summary), mention_author=False)


if __name__ == "__main__":
    token = os.getenv("DISCORD_TOKEN", "").strip().strip('"').strip("'")
    if not token:
        raise SystemExit("DISCORD_TOKEN is missing. Add your Discord bot token in Railway Variables.")
    bot.run(token)
