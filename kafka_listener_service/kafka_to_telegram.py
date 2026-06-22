import os
from kafka import KafkaConsumer
import json
import logging
from telegram import Update, Bot
from telegram.ext import ApplicationBuilder, ContextTypes, CommandHandler, MessageHandler, filters
import threading
import asyncio

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Токен Telegram бота из переменных окружения
TELEGRAM_BOT_TOKEN = os.environ.get("TELEGRAM_BOT_TOKEN")
if not TELEGRAM_BOT_TOKEN:
    logger.error("TELEGRAM_BOT_TOKEN environment variable not set.")
    exit(1)

# Здесь будем хранить chat_id пользователей, которым отправлять уведомления
# Для продакшена лучше использовать БД, но для прототипа достаточно In-Memory Set
CHAT_IDS = set()

async def start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    chat_id = update.effective_chat.id
    CHAT_IDS.add(chat_id)
    await context.bot.send_message(chat_id=chat_id, text="Привет! Я буду отправлять сюда уведомления об изменениях в БД. "
                                                        "Чтобы получать уведомления, просто напишите мне что-нибудь.")
    logger.info(f"Added chat ID: {chat_id}")

async def echo(update: Update, context: ContextTypes.DEFAULT_TYPE):
    # Просто добавляем chat_id любого, кто написал боту
    chat_id = update.effective_chat.id
    if chat_id not in CHAT_IDS:
        CHAT_IDS.add(chat_id)
        await context.bot.send_message(chat_id=chat_id, text="Спасибо! Теперь вы будете получать уведомления.")
        logger.info(f"Added chat ID: {chat_id} from echo.")
    # await context.bot.send_message(chat_id=update.effective_chat.id, text=update.message.text)


def consume_kafka_messages(bot_application):
    consumer = KafkaConsumer(
        os.environ.get('KAFKA_TOPIC', 'db_changes'),
        bootstrap_servers=[os.environ.get('KAFKA_BOOTSTRAP_SERVERS', 'kafka:9092')],
        auto_offset_reset='earliest',
        enable_auto_commit=True,
        group_id='telegram_bot_group',
        value_deserializer=lambda x: json.loads(x.decode('utf-8'))
    )
    logger.info("Starting Kafka Consumer for Telegram bot...")
    for message in consumer:
        event = message.value
        logger.info(f"Received Kafka event: {event}")
        msg_text = (
            f"Изменение в БД:\n"
            f"Таблица: {event.get('table')}\n"
            f"Тип: {event.get('type')}\n"
            f"Данные: {json.dumps(event.get('data'), indent=2, ensure_ascii=False)}\n"
            f"{'Старые данные: ' + json.dumps(event.get('old_data'), indent=2, ensure_ascii=False) if event.get('old_data') else ''}"
        )
        # Отправка сообщений асинхронно
        for chat_id in CHAT_IDS:
            try:
                # telegram-bot-api требует асинхронного вызова send_message
                # Запускаем его в текущем event loop
                asyncio.run_coroutine_threadsafe(
                    bot_application.bot.send_message(chat_id=chat_id, text=msg_text),
                    bot_application.loop # Используем event loop бота
                )
                logger.info(f"Scheduled message to chat {chat_id}")
            except Exception as e:
                logger.error(f"Error scheduling message to chat {chat_id}: {e}")

def main():
    application = ApplicationBuilder().token(TELEGRAM_BOT_TOKEN).build()
    application.add_handler(CommandHandler('start', start))
    application.add_handler(MessageHandler(filters.TEXT & (~filters.COMMAND), echo))


    # Запускаем Kafka-консьюмера в отдельном потоке
    # Он будет использовать loop бота для асинхронной отправки сообщений
    kafka_thread = threading.Thread(target=consume_kafka_messages, args=(application,), daemon=True)
    kafka_thread.start()

    logger.info("Starting Telegram Bot...")
    # Убедимся, что бот использует свой event loop
    application.run_polling(poll_interval=1)

if __name__ == '__main__':
    main()