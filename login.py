# Run once on your own computer, never on the server
from telethon.sync import TelegramClient
from telethon.sessions import StringSession

with TelegramClient(StringSession(), int(input("API_ID: ")), input("API_HASH: ")) as c:
    print("\nSESSION (keep secret):\n" + c.session.save())
    print("OWNER_ID:", c.get_me().id)
