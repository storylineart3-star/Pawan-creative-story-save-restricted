import asyncio, hmac, html, logging, os, re, signal
from aiohttp import web
from telethon import TelegramClient, events
from telethon.errors import FloodWaitError, SessionPasswordNeededError
from telethon.sessions import StringSession

logging.basicConfig(level=logging.INFO)
API_ID = int(os.environ["API_ID"])
API_HASH = os.environ["API_HASH"]
BOT_TOKEN = os.environ["BOT_TOKEN"]
LOGIN_KEY = os.environ["LOGIN_KEY"]
OWNER_ID = int(os.environ["OWNER_ID"])
MAX_BYTES = 500 * 1024 * 1024
MAX_RANGE = 50

LINK = re.compile(r"t\.me/(c/)?([\w]+)(?:/\d+)?/(\d+)(?:-(\d+))?")

user = None  # logged-in client, kept in memory only
pending = {}  # login in progress
bot = TelegramClient(StringSession(), API_ID, API_HASH)
lock = asyncio.Lock()


@bot.on(events.NewMessage(incoming=True, pattern=LINK.search))
async def handle(event):
    # Only you can use it; forwarded posts that contain links are ignored
    if event.sender_id != OWNER_ID or event.fwd_from:
        return
    private, chat, first, last = LINK.search(event.raw_text).groups()
    first = int(first)
    last = int(last or first)
    if not 0 <= last - first < MAX_RANGE:
        return await event.reply(f"Use a range of up to {MAX_RANGE} messages.")

    if not user:
        return await event.reply("Not logged in. Open your Render URL to log in.")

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


PAGE = """<!doctype html><meta name=viewport content="width=device-width,initial-scale=1">
<body style="font-family:sans-serif;max-width:22em;margin:2em auto;padding:0 1em">
<p>{msg}</p><form method=post autocomplete=off>{fields}<button>Continue</button></form>"""


def page(msg, step="phone", key=""):
    if step == "done":
        return web.Response(text=html.escape(msg))
    keyfield = (f'<input type=hidden name=key value="{html.escape(key)}">' if key
                else '<p><input type=password name=key placeholder="Login key" required>')
    kind, hint = {"phone": ("tel", "Phone, e.g. +91..."), "code": ("text", "Login code"),
                  "password": ("password", "Two-step password")}[step]
    fields = f'{keyfield}<p><input type={kind} name={step} placeholder="{hint}" required></p>'
    return web.Response(text=PAGE.format(msg=html.escape(msg), fields=fields), content_type="text/html")


async def show(request):
    if user:
        return page("Logged in. Send /logout to the bot when finished.", "done")
    return page("Log in to your Telegram account")


async def login(request):
    global user
    form = await request.post()
    key = form.get("key", "")
    if not hmac.compare_digest(key.encode(), LOGIN_KEY.encode()):
        await asyncio.sleep(3)
        return page("Wrong login key.")
    if user:
        return page("Already logged in.", "done")
    step = next((s for s in ("phone", "code", "password") if s in form), "phone")
    value = form.get(step, "")
    try:
        if step == "phone":
            if "client" in pending:
                await pending.pop("client").disconnect()
            client = TelegramClient(StringSession(), API_ID, API_HASH)
            await client.connect()
            sent = await client.send_code_request(value.strip())
            pending.update(client=client, phone=value.strip(), hash=sent.phone_code_hash)
            return page("Enter the code Telegram sent you.", "code", key)
        client = pending["client"]
        if step == "code":
            try:
                await client.sign_in(pending["phone"], value.strip(), phone_code_hash=pending["hash"])
            except SessionPasswordNeededError:
                return page("Enter your two-step password.", "password", key)
        else:
            await client.sign_in(password=value)
        if (await client.get_me()).id != OWNER_ID:
            await client.log_out()
            pending.clear()
            return page("This account is not the owner.")
        await client.get_dialogs()
        user = client
        pending.clear()
        return page("Logged in. Go back to Telegram and send your link.", "done")
    except KeyError:
        return page("Login expired. Start again.")
    except Exception as e:
        return page(f"Failed: {type(e).__name__}. Try again.", step, key if step != "phone" else "")


async def logout():
    global user
    if user:
        async with lock:
            await user.log_out()  # removes the session from your devices
            user = None


@bot.on(events.NewMessage(incoming=True, pattern=r"^/logout$"))
async def on_logout(event):
    if event.sender_id == OWNER_ID:
        await logout()
        await event.reply("Logged out.")


@bot.on(events.NewMessage(incoming=True))
async def status(event):
    logging.info("Message received from %s", event.sender_id)
    text = event.raw_text
    if event.fwd_from or LINK.search(text) or text == "/logout":
        return
    if event.sender_id != OWNER_ID:
        return await event.reply(f"Not authorised. Your ID is {event.sender_id}.")
    state = "logged in" if user else "not logged in, open your Render URL"
    await event.reply(f"Bot is running ({state}). Send a t.me message link.")


async def main():
    await bot.start(bot_token=BOT_TOKEN)
    app = web.Application()
    app.router.add_get("/", show)
    app.router.add_post("/", login)
    runner = web.AppRunner(app)
    await runner.setup()
    await web.TCPSite(runner, "0.0.0.0", int(os.getenv("PORT", 10000))).start()

    stop = asyncio.Event()
    for sig in (signal.SIGTERM, signal.SIGINT):
        asyncio.get_running_loop().add_signal_handler(sig, stop.set)
    await stop.wait()  # Render sends SIGTERM before sleeping or redeploying
    await logout()
    await bot.disconnect()


asyncio.run(main())
