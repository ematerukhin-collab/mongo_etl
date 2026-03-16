import asyncio
import traceback
from telegram import Bot

TOKEN = "8309117341:AAGvQdoamXSJctlu8a5ZquYkN_4e6dWj4hw"
CHAT_ID = "-4913911638"

async def send_error_to_telegram(error_text: str):
    bot = Bot(token=TOKEN)
    await bot.send_message(chat_id=CHAT_ID, text=f"❌ Ошибка:\n{error_text}")

def main_task():
    # тут твой код
    numbers = [1, 2, 3]
    print(numbers[5])  

if __name__ == "__main__":
    try:
        main_task()
    except Exception:
        error_text = traceback.format_exc()
        asyncio.run(send_error_to_telegram(error_text))
        raise