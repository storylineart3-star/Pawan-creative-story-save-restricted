import asyncio, os, re
from aiohttp import web
from telethon import TelegramClient, events
from telethon.errors import FloodWaitError
from telethon.sessions import StringSession

API_ID = int(os.environ["API_ID"])
API_HASH = os.environ["API_HASH"]
BOT_TOKEN = os.environ["BOT_TOKEN"]
SESSION = os.environ["SESSION"]
OWNER_ID = int(os.environ["OWNER_ID"])
MAX_BYTES = 500 * 1024 * 1024
MAX_RANGE = 50

LINK = re.compile(r"t\.me/(c/)?([\w]+)(?:/\d+)?/(\d+)(?:-(\d+))?")

user = TelegramClient(StringSession(SESSION), API_ID, API_HASH)
bot = TelegramClient(StringSession(), API_ID, API_HASH)
lock = asyncio.Lock()


@bot.on(events.NewMessage(incoming=True, pattern=LINK.search))
async def handle(event):
    # Only you can use it; forwarded posts that contain links are ignored
    if event.sender_id != OWNER_ID or event.fwd_from or event.media and not event.web_preview:
        return
    private, chat, first, last = LINK.search(event.raw_text).groups()
    first = int(first)
    last = int(last or first)
    if not 0 <= last - first < MAX_RANGE:
        return await event.reply(f"Use a range of up to {MAX_RANGE} messages.")

    async with lock:
        try:
            entity = await user.get_entity(int(f"-100{chat}") if private else chat)
            if getattr(entity, "noforwards", False):
                return await event.reply("This chat has saving disabled, so I won't copy from it.")

            me = await bot.get_me()
            sent = skipped = 0
            for msg in await user.get_messages(entity, ids=list(range(first, last + 1))):
                if not msg or msg.action or msg.noforwards or (msg.file and (msg.file.size or 0) > MAX_BYTES):
                    skipped += 1
                    continue
                await user.forward_messages(me.username, msg)  # no download needed
                sent += 1
                await asyncio.sleep(2)  # stay under rate limits
            await event.reply(f"Done. Sent: {sent}, skipped: {skipped}")
        except FloodWaitError as e:
            await event.reply(f"Telegram rate limit. Try again in {e.seconds} seconds.")
        except Exception as e:
            await event.reply(f"Failed: {type(e).__name__}")


async def main():
    # Render's free web service needs an open port
    app = web.Application()
    app.router.add_get("/", lambda r: web.Response(text="ok"))
    runner = web.AppRunner(app)
    await runner.setup()
    await web.TCPSite(runner, "0.0.0.0", int(os.getenv("PORT", 10000))).start()

    await user.connect()
    if not await user.is_user_authorized():
        raise SystemExit("SESSION is invalid. Run login.py again.")
    await user.get_dialogs()  # lets private channel IDs resolve
    await bot.start(bot_token=BOT_TOKEN)
    await bot.run_until_disconnected()


asyncio.run(main())
