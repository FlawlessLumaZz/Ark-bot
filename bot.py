import os
import re
import sqlite3
import asyncio
import random
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Tuple

import aiohttp
import discord
from discord import app_commands
from discord.ext import tasks
from dotenv import load_dotenv

# Optional: A2S (Day/Time, Upload Timer)
# pip install python-a2s
try:
    import a2s  # type: ignore
except Exception:
    a2s = None


# =========================================================
# ENV
# =========================================================
load_dotenv()

DISCORD_TOKEN = os.getenv("DISCORD_TOKEN", "").strip()
GUILD_ID = int(os.getenv("GUILD_ID", "0"))

WATCH_REFRESH_MINUTES = int(os.getenv("WATCH_REFRESH_MINUTES", "2") or "2")
GLOBAL_REFRESH_MINUTES = int(os.getenv("GLOBAL_REFRESH_MINUTES", "5") or "5")
CACHE_REFRESH_HOURS = int(os.getenv("CACHE_REFRESH_HOURS", "12") or "12")

ENABLE_A2S = os.getenv("ENABLE_A2S", "1").strip() not in ("0", "false", "False", "no", "NO")
A2S_TIMEOUT = float(os.getenv("A2S_TIMEOUT", "3.5") or "3.5")

# BattleMetrics
BM_BASE = "https://api.battlemetrics.com"
ASA_GAME_SLUG = "arksa"

# Local DB
DB_PATH = os.getenv("DB_PATH", "official_pegasus.db").strip() or "official_pegasus.db"

# Output block
SMALLS_RATES = [
    "Smalls Official Rates:",
    "┌──────────────────────────────────────────────────────────────┐",
    "│ Harvest x 4.5   XP x 4.5                                     │",
    "│ Taming  x 4.5   Mating x 0.5                                 │",
    "│ Mature  x 4     Hatch  x 4                                   │",
    "│ Cuddle  x 0.6   Imprint x 4                                  │",
    "│ Disable World Buffs: MATINGINTERVAL_DOWN, BABYMATURE_BOON     │",
    "└──────────────────────────────────────────────────────────────┘",
]


# =========================================================
# Utils
# =========================================================
def utc_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def safe(x: Any, fallback: str = "N/A") -> str:
    if x is None:
        return fallback
    s = str(x).strip()
    return s if s else fallback


def is_digits(s: str) -> bool:
    return bool(re.fullmatch(r"\d+", (s or "").strip()))


def extract_server_number(name: str) -> Optional[str]:
    m = re.search(r"(\d{3,6})\s*$", (name or "").strip())
    return m.group(1) if m else None


def guess_mode_from_name(name: str) -> str:
    n = (name or "").upper()
    if "-PVE-" in n and "-PVP-" not in n:
        return "PVE"
    if "-PVP-" in n or "PVP" in n:
        return "PVP"
    return "PVP"


def pegasus_block(lines: List[str]) -> str:
    return "```" + "\n" + "\n".join(lines) + "\n```"


# =========================================================
# DB
# =========================================================
class Db:
    def __init__(self, path: str):
        self.path = path
        self._init()

    def _con(self):
        return sqlite3.connect(self.path)

    def _init(self):
        with self._con() as con:
            con.execute("""
                CREATE TABLE IF NOT EXISTS watches (
                    guild_id TEXT NOT NULL,
                    channel_id TEXT NOT NULL,
                    server_number TEXT NOT NULL,
                    message_id TEXT NOT NULL,
                    created_utc TEXT NOT NULL,
                    PRIMARY KEY (guild_id, channel_id, server_number)
                )
            """)
            con.execute("""
                CREATE TABLE IF NOT EXISTS server_cache (
                    server_number TEXT PRIMARY KEY,
                    bm_server_id TEXT NOT NULL,
                    name TEXT NOT NULL,
                    mode TEXT NOT NULL,
                    ip TEXT,
                    port INTEGER,
                    map TEXT,
                    max_players INTEGER,
                    players INTEGER,
                    last_seen_utc TEXT,
                    updated_utc TEXT NOT NULL
                )
            """)
            con.execute("""
                CREATE TABLE IF NOT EXISTS globals (
                    key TEXT PRIMARY KEY,
                    value TEXT NOT NULL,
                    updated_utc TEXT NOT NULL
                )
            """)
            con.commit()

    # Watches
    def upsert_watch(self, guild_id: int, channel_id: int, server_number: str, message_id: int):
        with self._con() as con:
            con.execute("""
                INSERT INTO watches(guild_id, channel_id, server_number, message_id, created_utc)
                VALUES(?,?,?,?,?)
                ON CONFLICT(guild_id, channel_id, server_number)
                DO UPDATE SET message_id=excluded.message_id
            """, (str(guild_id), str(channel_id), server_number, str(message_id), utc_iso()))
            con.commit()

    def delete_watch(self, guild_id: int, channel_id: int, server_number: str) -> bool:
        with self._con() as con:
            cur = con.execute("""
                DELETE FROM watches WHERE guild_id=? AND channel_id=? AND server_number=?
            """, (str(guild_id), str(channel_id), server_number))
            con.commit()
            return cur.rowcount > 0

    def list_watches(self, guild_id: int) -> List[Tuple[str, str, str, str]]:
        with self._con() as con:
            cur = con.execute("""
                SELECT channel_id, server_number, message_id, created_utc
                FROM watches WHERE guild_id=?
                ORDER BY channel_id, server_number
            """, (str(guild_id),))
            return cur.fetchall()

    def watched_numbers(self, guild_id: int) -> List[str]:
        with self._con() as con:
            cur = con.execute("SELECT DISTINCT server_number FROM watches WHERE guild_id=?", (str(guild_id),))
            return [r[0] for r in cur.fetchall()]

    # Cache
    def cache_upsert(self, row: Dict[str, Any]):
        with self._con() as con:
            con.execute("""
                INSERT INTO server_cache(
                    server_number, bm_server_id, name, mode, ip, port, map, max_players, players, last_seen_utc, updated_utc
                )
                VALUES(?,?,?,?,?,?,?,?,?,?,?)
                ON CONFLICT(server_number) DO UPDATE SET
                    bm_server_id=excluded.bm_server_id,
                    name=excluded.name,
                    mode=excluded.mode,
                    ip=excluded.ip,
                    port=excluded.port,
                    map=excluded.map,
                    max_players=excluded.max_players,
                    players=excluded.players,
                    last_seen_utc=excluded.last_seen_utc,
                    updated_utc=excluded.updated_utc
            """, (
                row["server_number"],
                row["bm_server_id"],
                row["name"],
                row["mode"],
                row.get("ip"),
                row.get("port"),
                row.get("map"),
                row.get("max_players"),
                row.get("players"),
                row.get("last_seen_utc"),
                row["updated_utc"],
            ))
            con.commit()

    def cache_get(self, server_number: str) -> Optional[Dict[str, Any]]:
        with self._con() as con:
            cur = con.execute("""
                SELECT server_number, bm_server_id, name, mode, ip, port, map, max_players, players, last_seen_utc, updated_utc
                FROM server_cache WHERE server_number=?
            """, (server_number,))
            r = cur.fetchone()
            if not r:
                return None
            return {
                "server_number": r[0],
                "bm_server_id": r[1],
                "name": r[2],
                "mode": r[3],
                "ip": r[4],
                "port": r[5],
                "map": r[6],
                "max_players": r[7],
                "players": r[8],
                "last_seen_utc": r[9],
                "updated_utc": r[10],
            }

    def cache_count(self) -> int:
        with self._con() as con:
            cur = con.execute("SELECT COUNT(*) FROM server_cache")
            return int(cur.fetchone()[0] or 0)

    # Globals
    def set_global(self, key: str, value: str):
        with self._con() as con:
            con.execute("""
                INSERT INTO globals(key, value, updated_utc)
                VALUES(?,?,?)
                ON CONFLICT(key) DO UPDATE SET value=excluded.value, updated_utc=excluded.updated_utc
            """, (key, value, utc_iso()))
            con.commit()

    def get_global(self, key: str, default: str = "0") -> str:
        with self._con() as con:
            cur = con.execute("SELECT value FROM globals WHERE key=?", (key,))
            row = cur.fetchone()
            return row[0] if row else default


# =========================================================
# BattleMetrics client (Rate limit safe)
# =========================================================
class BMClient:
    def __init__(self):
        self._session: Optional[aiohttp.ClientSession] = None
        # Semaphore = “nicht zu viele gleichzeitig”
        self._sem = asyncio.Semaphore(3)

    async def close(self):
        if self._session and not self._session.closed:
            await self._session.close()

    async def session(self) -> aiohttp.ClientSession:
        if not self._session or self._session.closed:
            timeout = aiohttp.ClientTimeout(total=30)
            connector = aiohttp.TCPConnector(limit=10, ttl_dns_cache=300)
            self._session = aiohttp.ClientSession(timeout=timeout, connector=connector)
        return self._session

    async def get_json(self, path: str, params: Optional[dict] = None, max_tries: int = 6) -> dict:
        url = f"{BM_BASE}{path}"
        headers = {
            "Accept": "application/vnd.api+json",
            "User-Agent": "PegasusV3/1.0 (Discord Bot)",
        }

        async with self._sem:
            s = await self.session()

            backoff = 1.0
            for attempt in range(1, max_tries + 1):
                try:
                    async with s.get(url, params=params, headers=headers) as r:
                        if r.status == 429:
                            # Rate limit: respektiere Retry-After, sonst Backoff
                            ra = r.headers.get("Retry-After")
                            if ra and ra.isdigit():
                                wait_s = min(60, int(ra))
                            else:
                                wait_s = min(60, backoff + random.random())
                            await asyncio.sleep(wait_s)
                            backoff = min(60, backoff * 1.8)
                            continue

                        if r.status >= 400:
                            txt = await r.text()
                            raise RuntimeError(f"BM HTTP {r.status}: {txt[:250]}")

                        return await r.json()

                except asyncio.CancelledError:
                    raise
                except Exception as e:
                    if attempt >= max_tries:
                        raise
                    await asyncio.sleep(min(20, backoff + random.random()))
                    backoff = min(60, backoff * 1.6)

        raise RuntimeError("BM request failed (unknown)")

    @staticmethod
    def is_official(server_obj: dict) -> bool:
        attr = (server_obj.get("attributes") or {})
        det = (attr.get("details") or {})
        if det.get("official") is True:
            return True
        name = safe(attr.get("name"), "").upper()
        return ("-PVP-" in name) or ("-PVE-" in name) or ("OFFICIAL" in name)

    @staticmethod
    def server_fields(server_obj: dict) -> Dict[str, Any]:
        attr = (server_obj.get("attributes") or {})
        det = (attr.get("details") or {})
        name = safe(attr.get("name"), "Unknown")

        players_val = attr.get("players")
        if players_val is None:
            players_val = det.get("players")
        try:
            players_int = int(players_val or 0)
        except Exception:
            players_int = 0

        maxp_val = attr.get("maxPlayers")
        if maxp_val is None:
            maxp_val = det.get("maxPlayers")
        try:
            maxp_int = int(maxp_val) if maxp_val is not None else None
        except Exception:
            maxp_int = None

        return {
            "bm_server_id": safe(server_obj.get("id")),
            "name": name,
            "server_number": extract_server_number(name),
            "players": players_int,
            "max_players": maxp_int,
            "map": det.get("map") or det.get("mapName"),
            "ip": attr.get("ip"),
            "port": attr.get("port"),
            "last_seen_utc": attr.get("updatedAt") or attr.get("lastSeen"),
            "mode": guess_mode_from_name(name),
            "official": BMClient.is_official(server_obj),
        }

    async def get_server_detail(self, bm_server_id: str) -> Dict[str, Any]:
        res = await self.get_json(f"/servers/{bm_server_id}")
        data = res.get("data") or {}
        return self.server_fields(data)

    async def search_servers(self, q: str, size: int = 100) -> List[dict]:
        res = await self.get_json("/servers", params={
            "filter[search]": q,
            "filter[game]": ASA_GAME_SLUG,
            "page[size]": size,
        })
        return res.get("data", []) or []


# =========================================================
# A2S helper (optional)
# =========================================================
def parse_a2s_rules(rules: Dict[str, str]) -> Dict[str, str]:
    day = rules.get("Day") or rules.get("DAY") or rules.get("CurrentDay") or ""
    time_ = rules.get("Time") or rules.get("TIME") or rules.get("CurrentTime") or ""
    upload = rules.get("UploadTimer") or rules.get("UPLOADTIMER") or rules.get("Upload Timer") or ""
    if not upload:
        upload = rules.get("TributeUploadTimer") or rules.get("UploadTime") or ""

    if day and time_:
        day_time = f"Day: {day}, Time: {time_}"
    elif day:
        day_time = f"Day: {day}, Time: N/A"
    elif time_:
        day_time = f"Day: N/A, Time: {time_}"
    else:
        day_time = "Day: N/A, Time: N/A"

    upload_line = f"Upload Timer: {upload}" if upload else "Upload Timer: N/A"
    return {"day_time": day_time, "upload": upload_line}


async def a2s_fetch(ip: str, port: int) -> Tuple[Optional[dict], Optional[dict], Optional[str], Optional[int]]:
    """
    Returns: (info_obj, rules_dict, error_str, used_port)
    Tries multiple likely query ports.
    """
    if a2s is None:
        return None, None, "python-a2s not installed", None

    base_port = int(port)
    candidates: List[int] = []
    for p in [base_port, base_port + 1, base_port + 2, base_port + 10, 27015, 27016]:
        if 1 <= p <= 65535 and p not in candidates:
            candidates.append(p)

    def _try(one_port: int):
        try:
            addr = (ip, one_port)
            info = a2s.info(addr, timeout=A2S_TIMEOUT)
            rules = a2s.rules(addr, timeout=A2S_TIMEOUT)
            return info, rules, None, one_port
        except Exception as e:
            return None, None, str(e), None

    last_err = "timeout"
    for p in candidates:
        info, rules, err, used = await asyncio.to_thread(_try, p)
        if rules:
            return info, rules, None, used
        last_err = err or last_err

    return None, None, last_err, None


# =========================================================
# Cache builder + totals
# =========================================================
CACHE_QUERIES = [
    "OC-PVP", "OC-PVE",
    "EU-PVP", "EU-PVE",
    "NA-PVP", "NA-PVE",
    "ASIA-PVP", "ASIA-PVE",
    "SmallTribes",
    "TheIsland", "Scorched", "Aberration", "Extinction",
    "Center", "Ragnarok", "Valguero", "Fjordur",
    "Genesis", "Gen2",
    "-PVP-", "-PVE-",
    "Official",
]


async def build_official_cache(bm: BMClient, db: Db) -> Tuple[int, int]:
    seen_ids: set[str] = set()
    total_seen = 0
    total_cached = 0

    for q in CACHE_QUERIES:
        servers = []
        try:
            servers = await bm.search_servers(q, size=100)
        except Exception:
            continue

        for s in servers:
            sid = safe(s.get("id"), "")
            if not sid or sid in seen_ids:
                continue
            seen_ids.add(sid)
            total_seen += 1

            if not bm.is_official(s):
                continue

            f = bm.server_fields(s)
            if not f.get("server_number"):
                continue

            db.cache_upsert({
                "server_number": f["server_number"],
                "bm_server_id": f["bm_server_id"],
                "name": f["name"],
                "mode": f["mode"],
                "ip": f.get("ip"),
                "port": f.get("port"),
                "map": f.get("map"),
                "max_players": f.get("max_players"),
                "players": f.get("players"),
                "last_seen_utc": f.get("last_seen_utc"),
                "updated_utc": utc_iso(),
            })
            total_cached += 1

        # kleine Pause = weniger 429
        await asyncio.sleep(0.3)

    return total_seen, total_cached


async def totals_from_search_slices(bm: BMClient) -> Tuple[int, int]:
    pvp_total = 0
    pve_total = 0
    seen_ids: set[str] = set()

    for q in CACHE_QUERIES:
        try:
            servers = await bm.search_servers(q, size=100)
        except Exception:
            continue

        for s in servers:
            sid = safe(s.get("id"), "")
            if not sid or sid in seen_ids:
                continue
            seen_ids.add(sid)

            if not bm.is_official(s):
                continue

            f = bm.server_fields(s)
            players = int(f.get("players") or 0)
            if f.get("mode") == "PVE":
                pve_total += players
            else:
                pvp_total += players

        await asyncio.sleep(0.2)

    return pvp_total, pve_total


# =========================================================
# Discord Bot (Pegasus V3)
# =========================================================
class PegasusV3(discord.Client):
    def __init__(self):
        super().__init__(intents=discord.Intents.default())
        self.tree = app_commands.CommandTree(self)

        self.db = Db(DB_PATH)
        self.bm = BMClient()

    async def setup_hook(self):
        guild = discord.Object(id=GUILD_ID)
        self.tree.copy_global_to(guild=guild)
        await self.tree.sync(guild=guild)

        self.auto_refresh_cache.start()
        self.refresh_globals.start()
        self.refresh_watch_messages.start()

    async def close(self):
        await self.bm.close()
        await super().close()

    # ---------- Render ----------
    def render_server(self, number: str, detail: Dict[str, Any]) -> str:
        name = safe(detail.get("name"), f"Server {number}")
        players = safe(detail.get("players"), "0")
        maxp = safe(detail.get("max_players"), "?")
        map_name = safe(detail.get("map"), "N/A")
        mode = safe(detail.get("mode"), "PVP")
        platform = "STEAM"
        last_seen = safe(detail.get("last_seen_utc"), "N/A")

        pvp_online = self.db.get_global("pvpOnline", "0")
        pve_online = self.db.get_global("pveOnline", "0")

        day_time = safe(detail.get("day_time"), "Day: N/A, Time: N/A")
        upload_timer = safe(detail.get("upload_timer"), "Upload Timer: N/A")
        a2s_note = safe(detail.get("a2s_note"), "_A2S Rules failed: timed out_")

        lines = [
            name,
            "",
            f"🌐 Found Players: {players}/{maxp}",
            f"📊 Last Update: {last_seen}",
            "",
            f"🗺️ Map: {map_name}",
            f"💻 Platform: {platform}",
            f"✅ Mode: {mode} (online)",
            "",
            "🌍 Allow Download Chars: N/A",
            "🌍 Allow Download Items: N/A",
            "",
        ]
        lines += SMALLS_RATES
        lines += [
            "",
            f"PVP Official Online: {pvp_online}",
            f"PVE Official Online: {pve_online}",
            "",
            day_time,
            upload_timer,
            "",
            a2s_note,
        ]
        return pegasus_block(lines)

    # ---------- Data fetch ----------
    async def _add_a2s_fields(self, d: Dict[str, Any]) -> None:
        if not ENABLE_A2S:
            d["day_time"] = "Day: N/A, Time: N/A"
            d["upload_timer"] = "Upload Timer: N/A"
            d["a2s_note"] = "_A2S disabled._"
            return

        ip = d.get("ip")
        port = d.get("port")
        if not ip or not port:
            d["day_time"] = "Day: N/A, Time: N/A"
            d["upload_timer"] = "Upload Timer: N/A"
            d["a2s_note"] = "_A2S not available (missing IP/Port)._"
            return

        info, rules, err, used_port = await a2s_fetch(str(ip), int(port))
        if rules:
            parsed = parse_a2s_rules(rules)
            d["day_time"] = parsed["day_time"]
            d["upload_timer"] = parsed["upload"]
            if used_port and used_port != int(port):
                d["a2s_note"] = f"_A2S Rules OK (query port {used_port})._"
            else:
                d["a2s_note"] = "_A2S Rules OK._"
        else:
            d["day_time"] = "Day: N/A, Time: N/A"
            d["upload_timer"] = "Upload Timer: N/A"
            d["a2s_note"] = f"_A2S Rules failed: {safe(err,'timed out')[:120]}_"

    async def get_server_detail_by_number(self, number: str) -> Dict[str, Any]:
        # 1) Cache first
        cached = self.db.cache_get(number)
        if cached:
            # refresh detail by bm_server_id (1 request)
            f = await self.bm.get_server_detail(cached["bm_server_id"])
            cached.update({
                "name": f.get("name") or cached.get("name"),
                "mode": f.get("mode") or cached.get("mode"),
                "map": f.get("map") or cached.get("map"),
                "ip": f.get("ip") or cached.get("ip"),
                "port": f.get("port") or cached.get("port"),
                "max_players": f.get("max_players") or cached.get("max_players"),
                "players": f.get("players") if f.get("players") is not None else cached.get("players"),
                "last_seen_utc": f.get("last_seen_utc") or cached.get("last_seen_utc"),
            })
            await self._add_a2s_fields(cached)
            return cached

        # 2) Fallback: search by number
        servers = await self.bm.search_servers(number, size=50)
        official = [x for x in servers if self.bm.is_official(x)]

        picked = None
        end_pat = re.compile(rf"{re.escape(number)}\s*$")
        for x in official:
            nm = safe((x.get("attributes") or {}).get("name"), "")
            if end_pat.search(nm):
                picked = x
                break
        if not picked and official:
            picked = official[0]
        if not picked:
            raise RuntimeError("Official server not found. Try /refreshcache (und warte bei 429).")

        f = self.bm.server_fields(picked)
        if not f.get("server_number"):
            f["server_number"] = number

        # Save
        self.db.cache_upsert({
            "server_number": f["server_number"],
            "bm_server_id": f["bm_server_id"],
            "name": f["name"],
            "mode": f["mode"],
            "ip": f.get("ip"),
            "port": f.get("port"),
            "map": f.get("map"),
            "max_players": f.get("max_players"),
            "players": f.get("players"),
            "last_seen_utc": f.get("last_seen_utc"),
            "updated_utc": utc_iso(),
        })

        # Fresh detail
        detail = await self.bm.get_server_detail(f["bm_server_id"])
        detail["server_number"] = number
        await self._add_a2s_fields(detail)
        return detail

    # =====================================================
    # TASKS
    # =====================================================
    @tasks.loop(hours=CACHE_REFRESH_HOURS)
    async def auto_refresh_cache(self):
        # defensive: not too aggressive
        try:
            await build_official_cache(self.bm, self.db)
        except Exception:
            pass

    @auto_refresh_cache.before_loop
    async def before_cache(self):
        await self.wait_until_ready()

    @tasks.loop(minutes=GLOBAL_REFRESH_MINUTES)
    async def refresh_globals(self):
        try:
            pvp, pve = await totals_from_search_slices(self.bm)
            self.db.set_global("pvpOnline", str(pvp))
            self.db.set_global("pveOnline", str(pve))
        except Exception:
            # keep old values
            pass

    @refresh_globals.before_loop
    async def before_globals(self):
        await self.wait_until_ready()

    @tasks.loop(minutes=WATCH_REFRESH_MINUTES)
    async def refresh_watch_messages(self):
        rows = self.db.list_watches(GUILD_ID)
        if not rows:
            return

        for (ch_id, number, msg_id, created_utc) in rows:
            channel = self.get_channel(int(ch_id))
            if not isinstance(channel, discord.TextChannel):
                continue

            try:
                detail = await self.get_server_detail_by_number(number)
                content = (
                    f"Last Message Update: vor {WATCH_REFRESH_MINUTES} Minute\n"
                    + self.render_server(number, detail)
                )
                msg = await channel.fetch_message(int(msg_id))
                await msg.edit(content=content)

                # kleine pause pro watch -> weniger 429
                await asyncio.sleep(0.4)

            except Exception as e:
                try:
                    msg = await channel.fetch_message(int(msg_id))
                    await msg.edit(content=pegasus_block([
                        "ERROR",
                        "",
                        f"watch {number} update failed:",
                        safe(e, "unknown")[:180],
                        "",
                        "Wenn du 429 siehst: warte 2-5 Minuten und versuch es nochmal.",
                    ]))
                except Exception:
                    pass

    @refresh_watch_messages.before_loop
    async def before_watch_refresh(self):
        await self.wait_until_ready()


bot = PegasusV3()


# =========================================================
# Modal: /server
# =========================================================
class ServerModal(discord.ui.Modal, title="ASA Official Server"):
    number = discord.ui.TextInput(
        label="Server number (e.g. 9204)",
        placeholder="9204",
        required=True,
        max_length=10,
    )

    async def on_submit(self, interaction: discord.Interaction):
        await interaction.response.defer(ephemeral=True)

        num = str(self.number.value).strip()
        if not is_digits(num):
            await interaction.followup.send("Bitte nur die Server-Nummer eingeben (z.B. 9204).", ephemeral=True)
            return

        try:
            detail = await bot.get_server_detail_by_number(num)

            # If totals look empty, refresh once
            if bot.db.get_global("pvpOnline", "0") == "0" and bot.db.get_global("pveOnline", "0") == "0":
                try:
                    pvp, pve = await totals_from_search_slices(bot.bm)
                    bot.db.set_global("pvpOnline", str(pvp))
                    bot.db.set_global("pveOnline", str(pve))
                except Exception:
                    pass

            await interaction.followup.send(bot.render_server(num, detail), ephemeral=True)

        except Exception as e:
            await interaction.followup.send(f"Error: {e}", ephemeral=True)


# =========================================================
# Commands
# =========================================================
@bot.tree.command(name="server", description="Pegasus V3: query an ASA Official server by number")
async def cmd_server(interaction: discord.Interaction):
    await interaction.response.send_modal(ServerModal())


@bot.tree.command(name="watch", description="Post Pegasus V3 status in this channel and auto-refresh")
@app_commands.describe(number="Server number (e.g. 9204)")
async def cmd_watch(interaction: discord.Interaction, number: str):
    await interaction.response.defer(ephemeral=True)

    num = number.strip()
    if not is_digits(num):
        await interaction.followup.send("Bitte nur die Server-Nummer eingeben (z.B. 9204).", ephemeral=True)
        return
    if not isinstance(interaction.channel, discord.TextChannel):
        await interaction.followup.send("Nur in einem Text-Channel möglich.", ephemeral=True)
        return

    try:
        detail = await bot.get_server_detail_by_number(num)
        content = f"Last Message Update: vor {WATCH_REFRESH_MINUTES} Minute\n" + bot.render_server(num, detail)
        msg = await interaction.channel.send(content)
        bot.db.upsert_watch(interaction.guild_id, interaction.channel_id, num, msg.id)
        await interaction.followup.send(f"✅ Watch enabled für **{num}**.", ephemeral=True)
    except Exception as e:
        await interaction.followup.send(f"Error: {e}", ephemeral=True)


@bot.tree.command(name="unwatch", description="Stop auto-refresh for a watched server in this channel")
@app_commands.describe(number="Server number (e.g. 9204)")
async def cmd_unwatch(interaction: discord.Interaction, number: str):
    await interaction.response.defer(ephemeral=True)
    ok = bot.db.delete_watch(interaction.guild_id, interaction.channel_id, number.strip())
    await interaction.followup.send("✅ Unwatched." if ok else "Kein Watch für diese Nummer in diesem Channel gefunden.", ephemeral=True)


@bot.tree.command(name="watchlist", description="List watched servers")
async def cmd_watchlist(interaction: discord.Interaction):
    await interaction.response.defer(ephemeral=True)
    rows = bot.db.list_watches(interaction.guild_id)
    if not rows:
        await interaction.followup.send("Keine Watches aktiv.", ephemeral=True)
        return
    lines = ["Watches:"]
    for (ch, num, msg, created) in rows:
        lines.append(f"• <#{ch}> — {num} — msg {msg}")
    await interaction.followup.send("\n".join(lines)[:1900], ephemeral=True)


@bot.tree.command(name="totals", description="Show current PVP/PVE official online totals")
async def cmd_totals(interaction: discord.Interaction):
    await interaction.response.defer(ephemeral=True)

    # If totals empty: refresh now (but still rate-limit safe)
    if bot.db.get_global("pvpOnline", "0") == "0" and bot.db.get_global("pveOnline", "0") == "0":
        try:
            pvp, pve = await totals_from_search_slices(bot.bm)
            bot.db.set_global("pvpOnline", str(pvp))
            bot.db.set_global("pveOnline", str(pve))
        except Exception:
            pass

    pvp = bot.db.get_global("pvpOnline", "0")
    pve = bot.db.get_global("pveOnline", "0")
    cached = bot.db.cache_count()

    await interaction.followup.send(pegasus_block([
        "TOTALS",
        "",
        f"PVP Official Online: {pvp}",
        f"PVE Official Online: {pve}",
        "",
        f"Cache entries: {cached}",
        f"Updated: {utc_iso()}",
    ]), ephemeral=True)


@bot.tree.command(name="refreshcache", description="Rebuild official server cache (rate-limit safe)")
async def cmd_refreshcache(interaction: discord.Interaction):
    await interaction.response.defer(ephemeral=True)
    try:
        seen, cached = await build_official_cache(bot.bm, bot.db)
        await interaction.followup.send(pegasus_block([
            "CACHE REFRESH",
            "",
            f"Total servers scanned: {seen}",
            f"Official cached: {cached}",
            f"Cache size now: {bot.db.cache_count()}",
            f"Time: {utc_iso()}",
            "",
            "Wenn du 429 bekommst: Warte 2-5 Minuten und versuch es nochmal.",
        ]), ephemeral=True)
    except Exception as e:
        await interaction.followup.send(f"Error: {e}", ephemeral=True)


# =========================================================
# Run
# =========================================================
if __name__ == "__main__":
    if not DISCORD_TOKEN:
        raise RuntimeError("DISCORD_TOKEN missing in .env")
    if not GUILD_ID:
        raise RuntimeError("GUILD_ID missing in .env")

    bot.run(DISCORD_TOKEN)