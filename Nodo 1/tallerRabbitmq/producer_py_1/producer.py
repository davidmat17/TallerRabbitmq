import json
import os
import socket
import time
from datetime import datetime, timezone

import pika

HOST = os.getenv("RABBITMQ_HOST", "rabbitmq")
PORT = int(os.getenv("RABBITMQ_PORT", "5672"))
USER = os.getenv("RABBITMQ_USER", "software3")
PASSWORD = os.getenv("RABBITMQ_PASS", "Software3Rabbit2026!")
EXCHANGE = os.getenv("RABBITMQ_EXCHANGE", "workshop.events")
APP_NAME = os.getenv("APP_NAME", "producer_py")
LANGUAGE = os.getenv("LANGUAGE", "python")
INTERVAL = float(os.getenv("INTERVAL_SECONDS", "2"))

hostname = socket.gethostname()

def connect():
    while True:
        try:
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
            print(f"[{APP_NAME}] Conectado a RabbitMQ en {HOST}:{PORT}")
            return connection, channel
        except Exception as e:
            print(f"[{APP_NAME}] Error conectando a RabbitMQ: {e}. Reintentando en 5s...")
            time.sleep(5)

counter = 1
connection, channel = connect()

while True:
    try:
        if connection.is_closed:
            connection, channel = connect()

        payload = {
            "producer": APP_NAME,
            "language": LANGUAGE,
            "sequence": counter,
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "host": hostname,
            "message": f"Evento generado por {APP_NAME} #{counter}"
        }

        body = json.dumps(payload, ensure_ascii=False)
        channel.basic_publish(
            exchange=EXCHANGE,
            routing_key="",
            body=body,
            properties=pika.BasicProperties(
                content_type="application/json",
                delivery_mode=2
            )
        )

        print(f"[{APP_NAME}] Publicado -> {body}")
        counter += 1
        time.sleep(INTERVAL)

    except Exception as e:
        print(f"[{APP_NAME}] Error publicando: {e}. Reintentando conexión en 5s...")
        try:
            connection.close()
        except Exception:
            pass
        time.sleep(5)
        connection, channel = connect()
