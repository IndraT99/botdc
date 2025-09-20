# Mybot_full_mongo.py
# Discord music bot with MongoDB (motor) persistence.
# Full-featured: play (single/playlist/YouTube Music), queue, skip n, remove, clear, shuffle,
# loop (off|song|queue), volume, seek, nowplaying embed with thumbnail+duration,
# list queue, save/load playlist (Mongo), history, voteskip, lyrics (Genius optional), autodisconnect.

import os
import re
import json
import random
import time
import asyncio
import yt_dlp
import requests
from collections import deque, deque as _deque
from urllib.parse import urlparse, parse_qs
from typing import Optional

import discord
from discord.ext import commands
from dotenv import load_dotenv

# async mongo driver
from motor.motor_asyncio import AsyncIOMotorClient
import shutil

load_dotenv()

DISCORD_TOKEN = os.getenv("DISCORD_TOKEN")
MONGO_URI = os.getenv("MONGO_URI")
GENIUS_TOKEN = os.getenv("GENIUS_TOKEN")  # optional for lyrics scraping
PL_COLLECTION = "playlists"  # name of collection for playlists in DB

# FFMPEG detection: prefer packaged path, else fallback to PATH
PACKED_FFMPEG = os.path.join(os.getcwd(), "bin", "ffmpeg", "ffmpeg.exe")
if os.path.exists(PACKED_FFMPEG):
    FFMPEG_EXE = PACKED_FFMPEG
else:
    # try find in PATH
    possible = shutil.which("ffmpeg") or shutil.which("ffmpeg.exe")
    FFMPEG_EXE = possible if possible else None

if not DISCORD_TOKEN:
    raise RuntimeError("Please set DISCORD_TOKEN in environment or .env file")
if not MONGO_URI:
    raise RuntimeError("Please set MONGO_URI (MongoDB Atlas) in environment or .env file")

# ==== Globals & configuration ====
YOUTUBE_URL_REGEX = re.compile(
    r"(https?://)?(www\.)?(youtube\.com|youtu\.be|music.youtube.com)/.+", re.IGNORECASE
)
YDL_OPTS_FLAT = {"format": "bestaudio/best", "noplaylist": False, "extract_flat": True}
YDL_OPTS_FULL = {"format": "bestaudio/best", "noplaylist": True}

AUTO_DISCONNECT_SECONDS = int(os.getenv("AUTO_DISCONNECT_SECONDS", "300"))
HISTORY_SIZE = 25

# In-memory runtime (kept in addition to DB for speed)
SONG_QUEUES = {}   # guild_id -> deque of track dicts {id,title,url,thumbnail}
GUILD_STATE = {}   # guild_id -> dict: current, volume, loop, last_activity, votes, history, autodisconnect_task

# Setup bot
intents = discord.Intents.default()
intents.message_content = True
intents.voice_states = True
bot = commands.Bot(command_prefix="!", intents=intents, help_command=None)

# Setup Mongo
mongo = AsyncIOMotorClient(MONGO_URI)
db = mongo.get_default_database()
col_guilds = db["guilds"]         # store queue + state per guild
col_playlists = db[PL_COLLECTION] # user playlists

# ---- helpers ----
def ensure_guild_state(gid: str):
    st = GUILD_STATE.get(gid)
    if not st:
        st = {
            "current": None,
            "volume": 0.25,
            "loop": "off",
            "last_activity": time.time(),
            "votes": set(),
            "history": _deque(maxlen=HISTORY_SIZE),
            "autodisconnect_task": None
        }
        GUILD_STATE[gid] = st
    return st

def fmt_duration(seconds):
    try:
        seconds = int(seconds)
        mins, secs = divmod(seconds, 60)
        return f"{mins}:{secs:02d}"
    except Exception:
        return "?:??"

def clean_youtube_url(url: str) -> str:
    url = url.strip()
    url = url.replace("music.youtube.com", "www.youtube.com")
    parsed = urlparse(url)
    if "youtu.be" in parsed.netloc:
        video_id = parsed.path.strip("/")
        return f"https://www.youtube.com/watch?v={video_id}"
    if "youtube.com" in parsed.netloc:
        qs = parse_qs(parsed.query)
        if "v" in qs:
            return f"https://www.youtube.com/watch?v={qs['v'][0]}"
        if "list" in qs:
            return f"https://www.youtube.com/playlist?list={qs['list'][0]}"
    return url.split("&")[0].split("?")[0]

# ---- yt-dlp wrapper ----
def _extract_sync(query, ydl_opts):
    with yt_dlp.YoutubeDL(ydl_opts) as ydl:
        return ydl.extract_info(query, download=False)

async def search_ytdlp_async(query, ydl_opts):
    loop = asyncio.get_running_loop()
    return await loop.run_in_executor(None, lambda: _extract_sync(query, ydl_opts))

# ---- Mongo persistence helpers (async) ----
async def save_guild_state_to_db(gid: str):
    """Persist queue and state for guild gid."""
    queue_list = list(SONG_QUEUES.get(gid, []))
    # convert sets / deque / non-JSON types for state
    st = GUILD_STATE.get(gid, {})
    state_copy = {
        "current": st.get("current"),
        "volume": st.get("volume", 0.25),
        "loop": st.get("loop", "off"),
        "last_activity": st.get("last_activity", time.time()),
        "votes": list(st.get("votes", set())),
        "history": list(st.get("history", []))
    }
    await col_guilds.update_one(
        {"guild_id": gid},
        {"$set": {"queue": queue_list, "state": state_copy}},
        upsert=True
    )

async def load_guild_state_from_db(gid: str):
    doc = await col_guilds.find_one({"guild_id": gid})
    if not doc:
        SONG_QUEUES[gid] = deque()
        ensure_guild_state(gid)
        return
    SONG_QUEUES[gid] = deque(doc.get("queue", []))
    s = doc.get("state", {})
    st = ensure_guild_state(gid)
    st["current"] = s.get("current")
    st["volume"] = s.get("volume", 0.25)
    st["loop"] = s.get("loop", "off")
    st["last_activity"] = s.get("last_activity", time.time())
    st["votes"] = set(s.get("votes", []))
    st["history"] = _deque(s.get("history", []), maxlen=HISTORY_SIZE)

# playlist helpers
async def save_playlist_to_db(owner: str, name: str, tracks: list):
    await col_playlists.update_one(
        {"owner": owner, "name": name},
        {"$set": {"tracks": tracks}},
        upsert=True
    )

async def load_playlist_from_db(owner: str, name: str) -> Optional[list]:
    doc = await col_playlists.find_one({"owner": owner, "name": name})
    return doc["tracks"] if doc else None

async def list_playlists_db(owner: str) -> list:
    cursor = col_playlists.find({"owner": owner})
    return [d["name"] async for d in cursor]

# autodisconnect task
def schedule_autodisconnect(gid: str):
    st = ensure_guild_state(gid)
    if st.get("autodisconnect_task") and not st["autodisconnect_task"].done():
        return
    st["autodisconnect_task"] = asyncio.create_task(auto_disconnect_checker(gid))

async def auto_disconnect_checker(gid: str):
    await asyncio.sleep(5)
    while True:
        st = ensure_guild_state(gid)
        guild = bot.get_guild(int(gid))
        if not guild:
            return
        vc = guild.voice_client
        now = time.time()
        queue_empty = not SONG_QUEUES.get(gid)
        is_playing = vc and (vc.is_playing() or vc.is_paused())
        if vc and not is_playing and queue_empty and (now - st["last_activity"] > AUTO_DISCONNECT_SECONDS):
            try:
                await vc.disconnect(force=True)
            except Exception:
                pass
            SONG_QUEUES[gid] = deque()
            st["current"] = None
            await save_guild_state_to_db(gid)
            return
        await asyncio.sleep(10)

# ---- Bot events ----
@bot.event
async def on_ready():
    print(f"{bot.user} is online!")
    # preload guild states from DB (optional)
    async for doc in col_guilds.find({}):
        gid = doc["guild_id"]
        SONG_QUEUES[gid] = deque(doc.get("queue", []))
        s = doc.get("state", {})
        st = ensure_guild_state(gid)
        st["current"] = s.get("current")
        st["volume"] = s.get("volume", 0.25)
        st["loop"] = s.get("loop", "off")
        st["last_activity"] = s.get("last_activity", time.time())
        st["votes"] = set(s.get("votes", []))
        st["history"] = _deque(s.get("history", []), maxlen=HISTORY_SIZE)

@bot.event
async def on_voice_state_update(member, before, after):
    # if bot disconnected, clear runtime queue/state for that guild
    if member.bot:
        return
    guild = member.guild
    vc = guild.voice_client
    if vc is None:
        gid = str(guild.id)
        if gid in SONG_QUEUES:
            SONG_QUEUES[gid] = deque()
        if gid in GUILD_STATE:
            GUILD_STATE[gid]["current"] = None
        await save_guild_state_to_db(gid)

# ---- Commands ----

@bot.command(name="help")
async def help_cmd(ctx):
    txt = (
        "__**Music Bot commands**__\n"
        "• `!play <query|url>` — play song or playlist (YouTube/YouTube Music link or search)\n"
        "• `!skip [n]` — skip current or skip to nth track in queue\n"
        "• `!voteskip` — start/join a voteskip\n"
        "• `!pause`, `!resume`, `!stop`\n"
        "• `!seek mm:ss` — seek inside current track\n"
        "• `!volume <0.01-5.0>` — set playback volume\n"
        "• `!list` — show queue\n"
        "• `!remove <n>` — remove track n from queue\n"
        "• `!clear` — clear queue\n"
        "• `!shuffle` — shuffle queue\n"
        "• `!loop [off|song|queue]` — toggle loop mode\n"
        "• `!nowplaying` — show currently playing\n"
        "• `!songinfo` — show more info for current track\n"
        "• `!lyrics [query]` — get lyrics (Genius optional)\n"
        "• `!saveplaylist <name>` / `!loadplaylist <name>` — save/load playlist (Mongo)\n"
        "• `!history` — recently played tracks\n"
    )
    await ctx.send(txt)

@bot.command(name="play")
async def play(ctx: commands.Context, *, song_query: str):
    if not ctx.author.voice or not ctx.author.voice.channel:
        return await ctx.send("⚠️ You must be in a voice channel to play music.")

    guild_id = str(ctx.guild.id)
    ensure_guild_state(guild_id)
    schedule_autodisconnect(guild_id)

    voice_client = ctx.voice_client
    if voice_client is None:
        voice_client = await ctx.author.voice.channel.connect()
    elif ctx.author.voice.channel != voice_client.channel:
        await voice_client.move_to(ctx.author.voice.channel)

    # detect url vs search
    if YOUTUBE_URL_REGEX.match(song_query) or "music.youtube.com" in song_query:
        query = clean_youtube_url(song_query)
    else:
        query = f"ytsearch1:{song_query}"

    try:
        results = await search_ytdlp_async(query, YDL_OPTS_FLAT)
    except Exception as e:
        return await ctx.send(f"⚠️ Error extracting info: {e}")

    if not results:
        return await ctx.send("⚠️ No results found.")

    if SONG_QUEUES.get(guild_id) is None:
        SONG_QUEUES[guild_id] = deque()

    # tracks
    tracks = results.get("entries") if isinstance(results, dict) and results.get("entries") else [results]
    added = []
    for t in tracks:
        if not t:
            continue
        vid = t.get("id") if isinstance(t, dict) else None
        title = t.get("title") if isinstance(t, dict) else None
        if vid is None:
            continue
        track_info = {
            "id": vid,
            "title": title or "Untitled",
            "url": f"https://www.youtube.com/watch?v={vid}",
            "thumbnail": t.get("thumbnail") if isinstance(t, dict) else None
        }
        SONG_QUEUES[guild_id].append(track_info)
        added.append(track_info["title"])

    # persist
    await save_guild_state_to_db(guild_id)

    if voice_client.is_playing() or voice_client.is_paused():
        if len(added) == 1:
            await ctx.send(f"➕ Added to queue: **{added[0]}**")
        else:
            await ctx.send(f"📃 Added **{len(added)}** tracks to the queue.")
    else:
        await ctx.send(f"🎶 Now playing: **{added[0] if added else 'Untitled'}**")
        await play_next_song(voice_client, guild_id, ctx.channel)

async def play_next_song(voice_client: discord.VoiceClient, guild_id: str, channel: discord.abc.Messageable):
    st = ensure_guild_state(guild_id)
    st["last_activity"] = time.time()

    queue = SONG_QUEUES.get(guild_id) or deque()
    if not queue:
        try:
            await voice_client.disconnect(force=True)
        except Exception:
            pass
        st["current"] = None
        SONG_QUEUES[guild_id] = deque()
        await save_guild_state_to_db(guild_id)
        return

    # loop song handling
    if st["loop"] == "song" and st.get("current"):
        track_to_play = st["current"]
    else:
        track_to_play = queue.popleft()

    url = f"https://www.youtube.com/watch?v={track_to_play['id']}"
    try:
        info = await search_ytdlp_async(url, YDL_OPTS_FULL)
    except Exception as e:
        await channel.send(f"⚠️ Failed to get track info: {e}")
        return await play_next_song(voice_client, guild_id, channel)

    audio_url = info.get("url")
    title = info.get("title", track_to_play.get("title", "Untitled"))
    thumbnail = info.get("thumbnail") or track_to_play.get("thumbnail")
    duration = info.get("duration")

    st["current"] = {
        "id": track_to_play["id"],
        "title": title,
        "url": url,
        "thumbnail": thumbnail,
        "duration": duration
    }
    st["history"].appendleft(st["current"])
    st["votes"].clear()

    # persist state
    await save_guild_state_to_db(guild_id)

    ffmpeg_options = {
        "before_options": "-reconnect 1 -reconnect_streamed 1 -reconnect_delay_max 5",
        "options": "-vn"
    }

    try:
        # choose ffmpeg executable if available else rely on PATH
        if FFMPEG_EXE:
            source = discord.FFmpegPCMAudio(audio_url, executable=FFMPEG_EXE, **ffmpeg_options)
        else:
            source = discord.FFmpegPCMAudio(audio_url, **ffmpeg_options)
        volume = st.get("volume", 0.25)
        source = discord.PCMVolumeTransformer(source, volume=volume)
    except Exception as e:
        await channel.send(f"⚠️ Failed to create audio source: {e}")
        return

    def _after_play(err):
        if err:
            print("Playback error:", err)
        # loop handling after finishing
        try:
            loop_mode = st.get("loop", "off")
            if loop_mode == "song" and st.get("current"):
                SONG_QUEUES[guild_id].appendleft({
                    "id": st["current"]["id"],
                    "title": st["current"]["title"],
                    "url": st["current"]["url"],
                    "thumbnail": st["current"]["thumbnail"]
                })
            elif loop_mode == "queue" and st.get("current"):
                SONG_QUEUES[guild_id].append({
                    "id": st["current"]["id"],
                    "title": st["current"]["title"],
                    "url": st["current"]["url"],
                    "thumbnail": st["current"]["thumbnail"]
                })
        except Exception as e:
            print("loop handling error:", e)
        # save and schedule next
        asyncio.run_coroutine_threadsafe(save_guild_state_to_db(guild_id), bot.loop)
        asyncio.run_coroutine_threadsafe(play_next_song(voice_client, guild_id, channel), bot.loop)

    try:
        voice_client.play(source, after=_after_play)
    except Exception as e:
        await channel.send(f"⚠️ Failed to play audio: {e}")
        return

    # send now playing embed
    embed = discord.Embed(title="🎶 Now Playing", description=f"[{title}]({url})", color=discord.Color.blue())
    if thumbnail:
        embed.set_thumbnail(url=thumbnail)
    if duration:
        embed.add_field(name="⏱ Duration", value=fmt_duration(duration))
    embed.set_footer(text=f"Volume: {int(st.get('volume',0.25)*100)}% | Loop: {st.get('loop','off')}")
    try:
        await channel.send(embed=embed)
    except Exception:
        pass
    st["last_activity"] = time.time()
    await save_guild_state_to_db(guild_id)

@bot.command(name="skip")
async def skip(ctx: commands.Context, position: int = 1):
    vc = ctx.voice_client
    gid = str(ctx.guild.id)
    if not vc or not (vc.is_playing() or vc.is_paused()):
        return await ctx.send("⚠️ Not playing anything to skip.")
    if gid not in SONG_QUEUES or not SONG_QUEUES[gid]:
        vc.stop()
        await save_guild_state_to_db(gid)
        return await ctx.send("⏭️ Skipped (no queued tracks).")

    if position <= 1:
        vc.stop()
        await save_guild_state_to_db(gid)
        return await ctx.send("⏭️ Skipped the current song.")

    if position > len(SONG_QUEUES[gid]):
        return await ctx.send(f"⚠️ Queue only has {len(SONG_QUEUES[gid])} songs.")

    for _ in range(position - 1):
        if SONG_QUEUES[gid]:
            SONG_QUEUES[gid].popleft()
    vc.stop()
    await save_guild_state_to_db(gid)
    return await ctx.send(f"⏭️ Skipped to track #{position}.")

@bot.command(name="voteskip")
async def voteskip(ctx: commands.Context):
    vc = ctx.voice_client
    gid = str(ctx.guild.id)
    st = ensure_guild_state(gid)
    if not vc or not (vc.is_playing() or vc.is_paused()):
        return await ctx.send("⚠️ Nothing is playing to voteskip.")
    if not ctx.author.voice or ctx.author.voice.channel != vc.channel:
        return await ctx.send("⚠️ You must be in the same voice channel to vote.")
    members = [m for m in vc.channel.members if not m.bot]
    threshold = max(1, (len(members) // 2) + 1)
    st["votes"].add(ctx.author.id)
    votes = len(st["votes"])
    if votes >= threshold:
        st["votes"].clear()
        vc.stop()
        await save_guild_state_to_db(gid)
        return await ctx.send(f"⏭️ Vote passed ({votes}/{len(members)}). Skipping.")
    else:
        await save_guild_state_to_db(gid)
        return await ctx.send(f"🗳 {ctx.author.display_name} voted to skip ({votes}/{threshold} required).")

@bot.command(name="remove")
async def remove(ctx: commands.Context, index: int):
    gid = str(ctx.guild.id)
    if gid not in SONG_QUEUES or not SONG_QUEUES[gid]:
        return await ctx.send("📭 Queue is empty.")
    if index < 1 or index > len(SONG_QUEUES[gid]):
        return await ctx.send("⚠️ Invalid track number.")
    lst = list(SONG_QUEUES[gid])
    removed = lst.pop(index - 1)
    SONG_QUEUES[gid] = deque(lst)
    await save_guild_state_to_db(gid)
    return await ctx.send(f"❌ Removed **{removed['title']}** from queue.")

@bot.command(name="clear")
async def clear_queue(ctx: commands.Context):
    gid = str(ctx.guild.id)
    SONG_QUEUES[gid] = deque()
    await save_guild_state_to_db(gid)
    return await ctx.send("🧹 Queue cleared.")

@bot.command(name="shuffle")
async def shuffle_cmd(ctx: commands.Context):
    gid = str(ctx.guild.id)
    if gid not in SONG_QUEUES or not SONG_QUEUES[gid]:
        return await ctx.send("📭 Queue is empty.")
    lst = list(SONG_QUEUES[gid])
    random.shuffle(lst)
    SONG_QUEUES[gid] = deque(lst)
    await save_guild_state_to_db(gid)
    return await ctx.send("🔀 Queue shuffled.")

@bot.command(name="loop")
async def loop_cmd(ctx: commands.Context, mode: str = None):
    gid = str(ctx.guild.id)
    st = ensure_guild_state(gid)
    if mode is None:
        return await ctx.send(f"Loop is `{st['loop']}`. Usage: `!loop off|song|queue`")
    mode = mode.lower()
    if mode not in ("off", "song", "queue"):
        return await ctx.send("⚠️ Invalid mode. Use `off`, `song`, or `queue`.")
    st["loop"] = mode
    await save_guild_state_to_db(gid)
    return await ctx.send(f"🔁 Loop mode set to `{mode}`.")

@bot.command(name="nowplaying")
async def nowplaying(ctx: commands.Context):
    gid = str(ctx.guild.id)
    st = GUILD_STATE.get(gid)
    if not st or not st.get("current"):
        return await ctx.send("📭 Nothing is playing right now.")
    cur = st["current"]
    embed = discord.Embed(title="🎶 Now Playing", description=f"[{cur['title']}]({cur['url']})", color=discord.Color.blue())
    if cur.get("thumbnail"):
        embed.set_thumbnail(url=cur["thumbnail"])
    if cur.get("duration"):
        embed.add_field(name="⏱ Duration", value=fmt_duration(cur["duration"]))
    embed.set_footer(text=f"Loop: {st.get('loop','off')} | Volume: {int(st.get('volume',0.25)*100)}%")
    await ctx.send(embed=embed)

@bot.command(name="songinfo")
async def songinfo(ctx: commands.Context):
    gid = str(ctx.guild.id)
    st = GUILD_STATE.get(gid)
    if not st or not st.get("current"):
        return await ctx.send("📭 Nothing is playing.")
    cur = st["current"]
    try:
        info = await search_ytdlp_async(cur["url"], YDL_OPTS_FULL)
    except Exception:
        info = {}
    uploader = info.get("uploader") or info.get("uploader_id") or "Unknown"
    views = info.get("view_count")
    published = info.get("upload_date")
    embed = discord.Embed(title=cur["title"], url=cur["url"], color=discord.Color.purple())
    if cur.get("thumbnail"):
        embed.set_thumbnail(url=cur["thumbnail"])
    embed.add_field(name="Uploader", value=uploader, inline=True)
    if views:
        embed.add_field(name="Views", value=str(views), inline=True)
    if published:
        embed.add_field(name="Upload date", value=str(published), inline=True)
    await ctx.send(embed=embed)

@bot.command(name="history")
async def history_cmd(ctx: commands.Context, limit: int = 10):
    gid = str(ctx.guild.id)
    st = GUILD_STATE.get(gid)
    if not st or not st.get("history"):
        return await ctx.send("📭 No history available.")
    items = list(st["history"])[:limit]
    desc = "\n".join([f"**{i+1}.** {t['title']}" for i, t in enumerate(items)])
    embed = discord.Embed(title="🕘 Recently played", description=desc or "None", color=discord.Color.dark_gold())
    await ctx.send(embed=embed)

@bot.command(name="saveplaylist")
async def saveplaylist(ctx: commands.Context, name: str):
    gid = str(ctx.guild.id)
    if gid not in SONG_QUEUES or not SONG_QUEUES[gid]:
        return await ctx.send("📭 Queue is empty; nothing to save.")
    owner = str(ctx.author.id)
    tracks = list(SONG_QUEUES[gid])
    await save_playlist_to_db(owner, name, tracks)
    return await ctx.send(f"💾 Playlist `{name}` saved to MongoDB for you.")

@bot.command(name="loadplaylist")
async def loadplaylist(ctx: commands.Context, name: str):
    owner = str(ctx.author.id)
    tracks = await load_playlist_from_db(owner, name)
    if not tracks:
        return await ctx.send("⚠️ Playlist not found.")
    gid = str(ctx.guild.id)
    ensure_guild_state(gid)
    if SONG_QUEUES.get(gid) is None:
        SONG_QUEUES[gid] = deque()
    for t in tracks:
        SONG_QUEUES[gid].append(t)
    await save_guild_state_to_db(gid)
    await ctx.send(f"✅ Loaded playlist `{name}` with {len(tracks)} tracks.")
    vc = ctx.voice_client
    if not vc or not (vc.is_playing() or vc.is_paused()):
        # connect if needed and start
        vc = ctx.voice_client or await ctx.author.voice.channel.connect()
        await play_next_song(vc, gid, ctx.channel)

@bot.command(name="myplaylists")
async def myplaylists(ctx: commands.Context):
    owner = str(ctx.author.id)
    names = await list_playlists_db(owner)
    if not names:
        return await ctx.send("⚠️ You have no saved playlists.")
    await ctx.send("📂 Your playlists: " + ", ".join(names))

@bot.command(name="volume")
async def volume_cmd(ctx: commands.Context, vol: float):
    gid = str(ctx.guild.id)
    st = ensure_guild_state(gid)
    if vol <= 0 or vol > 5.0:
        return await ctx.send("⚠️ Volume must be > 0 and <= 5.0")
    st["volume"] = vol
    vc = ctx.voice_client
    if vc and vc.source and isinstance(vc.source, discord.PCMVolumeTransformer):
        vc.source.volume = vol
    await save_guild_state_to_db(gid)
    await ctx.send(f"🔊 Volume set to {int(vol*100)}%")

@bot.command(name="seek")
async def seek_cmd(ctx: commands.Context, timestamp: str):
    voice_client = ctx.voice_client
    guild_id = str(ctx.guild.id)

    if not voice_client or not voice_client.is_connected():
        await ctx.send("⚠️ Bot is not connected to a voice channel.")
        return

    if guild_id not in SONG_QUEUES or not SONG_QUEUES[guild_id]:
        await ctx.send("⚠️ Queue is empty.")
        return

    # parse timestamp mm:ss or seconds
    try:
        if ":" in timestamp:
            mins, secs = map(int, timestamp.split(":"))
            seek_time = mins * 60 + secs
        else:
            seek_time = int(timestamp)
    except Exception:
        return await ctx.send("⚠️ Invalid time format. Use mm:ss or seconds.")

    # Save current song snapshot (don't rely on queue after stop)
    current_song = None
    st = ensure_guild_state(guild_id)
    if st.get("current"):
        current_song = st["current"].copy()
    else:
        # fallback to first in queue
        current_song = SONG_QUEUES[guild_id][0].copy()

    url = current_song.get("url") or f"https://www.youtube.com/watch?v={current_song['id']}"

    # Stop safely without triggering next
    if voice_client.is_playing() or voice_client.is_paused():
        try:
            if hasattr(voice_client, "_player") and voice_client._player:
                voice_client._player.after = None
        except Exception:
            pass
        # cleanup existing ffmpeg process if possible
        try:
            if hasattr(voice_client, "source") and hasattr(voice_client.source, "cleanup"):
                voice_client.source.cleanup()
        except Exception:
            pass
        voice_client.stop()

    before = f"-ss {seek_time} -reconnect 1 -reconnect_streamed 1 -reconnect_delay_max 5"
    ffmpeg_options = {"before_options": before, "options": "-vn"}

    try:
        if FFMPEG_EXE:
            source = discord.FFmpegPCMAudio(url, executable=FFMPEG_EXE, **ffmpeg_options)
        else:
            source = discord.FFmpegPCMAudio(url, **ffmpeg_options)
        vol = st.get("volume", 0.25)
        source = discord.PCMVolumeTransformer(source, volume=vol)
        voice_client.play(source)
        embed = discord.Embed(
            title="🎵 Now Playing (Seek)",
            description=f"[{current_song.get('title','Untitled')}]({url})\n⏩ Seeked to **{fmt_duration(seek_time)}**",
            color=discord.Color.blue()
        )
        await ctx.send(embed=embed)
    except Exception as e:
        await ctx.send(f"⚠️ Failed to play audio at seek position: {e}")

# Lyrics helpers (Genius optional, fallback)
def genius_search_lyrics(query):
    if not GENIUS_TOKEN:
        return None
    headers = {"Authorization": f"Bearer {GENIUS_TOKEN}"}
    try:
        s = requests.get("https://api.genius.com/search", params={"q": query}, headers=headers, timeout=10)
        if s.status_code != 200:
            return None
        data = s.json()
        hits = data.get("response", {}).get("hits", [])
        if not hits:
            return None
        url = hits[0]["result"]["url"]
        page = requests.get(url, timeout=10)
        from bs4 import BeautifulSoup  # optional
        html = BeautifulSoup(page.text, "html.parser")
        lyrics_div = html.find("div", class_="lyrics")
        if lyrics_div:
            return lyrics_div.get_text(strip=True, separator="\n")
        lyrics = "\n".join([div.get_text(separator="\n").strip() for div in html.find_all("div", class_=re.compile("^Lyrics__Container"))])
        return lyrics or None
    except Exception:
        return None

def lyrics_ovh(query):
    try:
        r = requests.get(f"https://api.lyrics.ovh/v1/{query}", timeout=8)
        if r.status_code == 200:
            return r.json().get("lyrics")
    except Exception:
        pass
    return None

@bot.command(name="lyrics")
async def lyrics_cmd(ctx: commands.Context, *, q: str = None):
    gid = str(ctx.guild.id)
    st = GUILD_STATE.get(gid)
    if q is None:
        if not st or not st.get("current"):
            return await ctx.send("⚠️ Provide query or play a song first.")
        q = st["current"]["title"]
    l = None
    if GENIUS_TOKEN:
        l = genius_search_lyrics(q)
    if not l:
        if " - " in q:
            artist, title = q.split(" - ", 1)
            l = lyrics_ovh(f"{artist}/{title}")
        else:
            l = lyrics_ovh(q)
    if not l:
        return await ctx.send("❌ Lyrics not found.")
    if len(l) > 1900:
        l = l[:1900] + "\n\n... (truncated)"
    embed = discord.Embed(title=f"Lyrics: {q}", description=f"```\n{l}\n```", color=discord.Color.dark_teal())
    await ctx.send(embed=embed)

@bot.command(name="list")
async def list_cmd(ctx: commands.Context):
    gid = str(ctx.guild.id)
    q = SONG_QUEUES.get(gid)
    if not q:
        return await ctx.send("📭 Queue is empty.")
    lines = []
    for i, t in enumerate(q):
        lines.append(f"**{i+1}.** {t.get('title')}")
    page = "\n".join(lines[:50])
    embed = discord.Embed(title="🎵 Queue", description=page, color=discord.Color.green())
    await ctx.send(embed=embed)

# Run
bot.run(DISCORD_TOKEN)
