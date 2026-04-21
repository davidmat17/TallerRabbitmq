import os
import time

import pika

HOST = os.getenv("RABBITMQ_HOST", "rabbitmq")
PORT = int(os.getenv("RABBITMQ_PORT", "5672"))
USER = os.getenv("RABBITMQ_USER", "software3")
PASSWORD = os.getenv("RABBITMQ_PASS", "Software3Rabbit2026!")
EXCHANGE = os.getenv("RABBITMQ_EXCHANGE", "workshop.events")
APP_NAME = os.getenv("APP_NAME", "consumer_py_1")
QUEUE_NAME = os.getenv("QUEUE_NAME", "q.consumer_py_1")
LANGUAGE = os.getenv("LANGUAGE", "python")

def run_consumer():
    credentials = pika.PlainCredentials(USER, PASSWORD)
    params = pika.ConnectionParameters(
        host=HOST,
        port=PORT,
        credentials=credentials,
        heartbeat=30
    )
    connection = pika.BlockingConnection(params)
    channel = connection.channel()

    channel.exchange_declare(exchange=EXCHANGE, exchange_type="fanout", durable=True)
    channel.queue_declare(queue=QUEUE_NAME, durable=True)
    channel.queue_bind(exchange=EXCHANGE, queue=QUEUE_NAME)
    channel.basic_qos(prefetch_count=1)

    print(f"[{APP_NAME}] Conectado. Cola={QUEUE_NAME}, exchange={EXCHANGE}, lenguaje={LANGUAGE}")

    def callback(ch, method, properties, body):
        payload = body.decode("utf-8")
        print(f"[{APP_NAME}] Recibido -> {payload}")
        ch.basic_ack(delivery_tag=method.delivery_tag)

    channel.basic_consume(queue=QUEUE_NAME, on_message_callback=callback, auto_ack=False)
    channel.start_consuming()

while True:
    try:
        run_consumer()
    except Exception as e:
        print(f"[{APP_NAME}] Error consumiendo: {e}. Reintentando en 5s...")
        time.sleep(5)
