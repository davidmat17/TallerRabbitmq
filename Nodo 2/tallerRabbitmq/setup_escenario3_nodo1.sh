#!/usr/bin/env bash
set -euo pipefail

BASE="/opt/tallerRabbitmq/escenario3/nodo1"

# CAMBIA ESTA IP POR LA IP REAL DEL DROPLET BROKER
BROKER_IP="146.190.69.150"

mkdir -p "$BASE"
cd "$BASE"

mkdir -p \
  producer_py_1 \
  producer_java_1/src/main/java \
  consumer_py_1 \
  consumer_java_1/src/main/java

cat > .env <<EOF
RABBITMQ_HOST=${BROKER_IP}
RABBITMQ_PORT=5672
RABBITMQ_USER=software3
RABBITMQ_PASS=Software3Rabbit2026!
RABBITMQ_EXCHANGE=workshop.events
EOF

cat > docker-compose.yml <<'EOF'
services:
  producer_py_1:
    build: ./producer_py_1
    container_name: s3_n1_producer_py_1
    restart: unless-stopped
    env_file:
      - .env
    environment:
      APP_NAME: producer_py_1
      LANGUAGE: python
      INTERVAL_SECONDS: 2

  producer_java_1:
    build: ./producer_java_1
    container_name: s3_n1_producer_java_1
    restart: unless-stopped
    env_file:
      - .env
    environment:
      APP_NAME: producer_java_1
      LANGUAGE: java
      INTERVAL_SECONDS: 3

  consumer_py_1:
    build: ./consumer_py_1
    container_name: s3_n1_consumer_py_1
    restart: unless-stopped
    env_file:
      - .env
    environment:
      APP_NAME: consumer_py_1
      LANGUAGE: python
      QUEUE_NAME: q.consumer_py_1

  consumer_java_1:
    build: ./consumer_java_1
    container_name: s3_n1_consumer_java_1
    restart: unless-stopped
    env_file:
      - .env
    environment:
      APP_NAME: consumer_java_1
      LANGUAGE: java
      QUEUE_NAME: q.consumer_java_1
EOF

# Python producer
cat > producer_py_1/requirements.txt <<'EOF'
pika==1.3.2
EOF

cat > producer_py_1/Dockerfile <<'EOF'
FROM python:3.11-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY producer.py .
CMD ["python", "producer.py"]
EOF

cat > producer_py_1/producer.py <<'EOF'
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
APP_NAME = os.getenv("APP_NAME", "producer_py_1")
LANGUAGE = os.getenv("LANGUAGE", "python")
INTERVAL = float(os.getenv("INTERVAL_SECONDS", "2"))
hostname = socket.gethostname()

def connect():
    while True:
        try:
            credentials = pika.PlainCredentials(USER, PASSWORD)
            params = pika.ConnectionParameters(host=HOST, port=PORT, credentials=credentials, heartbeat=30)
            connection = pika.BlockingConnection(params)
            channel = connection.channel()
            channel.exchange_declare(exchange=EXCHANGE, exchange_type="fanout", durable=True)
            print(f"[{APP_NAME}] Conectado a RabbitMQ en {HOST}:{PORT}")
            return connection, channel
        except Exception as e:
            print(f"[{APP_NAME}] Error conectando: {e}. Reintentando en 5s...")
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
            properties=pika.BasicProperties(content_type="application/json", delivery_mode=2)
        )

        print(f"[{APP_NAME}] Publicado -> {body}")
        counter += 1
        time.sleep(INTERVAL)

    except Exception as e:
        print(f"[{APP_NAME}] Error publicando: {e}. Reintentando en 5s...")
        try:
            connection.close()
        except Exception:
            pass
        time.sleep(5)
        connection, channel = connect()
EOF

# Python consumer
cat > consumer_py_1/requirements.txt <<'EOF'
pika==1.3.2
EOF

cat > consumer_py_1/Dockerfile <<'EOF'
FROM python:3.11-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY consumer.py .
CMD ["python", "consumer.py"]
EOF

cat > consumer_py_1/consumer.py <<'EOF'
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

def run_consumer():
    credentials = pika.PlainCredentials(USER, PASSWORD)
    params = pika.ConnectionParameters(host=HOST, port=PORT, credentials=credentials, heartbeat=30)
    connection = pika.BlockingConnection(params)
    channel = connection.channel()

    channel.exchange_declare(exchange=EXCHANGE, exchange_type="fanout", durable=True)
    channel.queue_declare(queue=QUEUE_NAME, durable=True)
    channel.queue_bind(exchange=EXCHANGE, queue=QUEUE_NAME)
    channel.basic_qos(prefetch_count=1)

    print(f"[{APP_NAME}] Conectado. Cola={QUEUE_NAME}, exchange={EXCHANGE}")

    def callback(ch, method, properties, body):
        print(f"[{APP_NAME}] Recibido -> {body.decode('utf-8')}")
        ch.basic_ack(delivery_tag=method.delivery_tag)

    channel.basic_consume(queue=QUEUE_NAME, on_message_callback=callback, auto_ack=False)
    channel.start_consuming()

while True:
    try:
        run_consumer()
    except Exception as e:
        print(f"[{APP_NAME}] Error consumiendo: {e}. Reintentando en 5s...")
        time.sleep(5)
EOF

# Java producer
cat > producer_java_1/pom.xml <<'EOF'
<project xmlns="http://maven.apache.org/POM/4.0.0"
         xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
         xsi:schemaLocation="http://maven.apache.org/POM/4.0.0 http://maven.apache.org/xsd/maven-4.0.0.xsd">
    <modelVersion>4.0.0</modelVersion>
    <groupId>com.software3</groupId>
    <artifactId>producer-java-1</artifactId>
    <version>1.0.0</version>
    <properties>
        <maven.compiler.source>17</maven.compiler.source>
        <maven.compiler.target>17</maven.compiler.target>
        <project.build.sourceEncoding>UTF-8</project.build.sourceEncoding>
    </properties>
    <dependencies>
        <dependency>
            <groupId>com.rabbitmq</groupId>
            <artifactId>amqp-client</artifactId>
            <version>5.21.0</version>
        </dependency>
    </dependencies>
    <build>
        <plugins>
            <plugin>
                <groupId>org.apache.maven.plugins</groupId>
                <artifactId>maven-shade-plugin</artifactId>
                <version>3.5.1</version>
                <executions>
                    <execution>
                        <phase>package</phase>
                        <goals><goal>shade</goal></goals>
                        <configuration>
                            <transformers>
                                <transformer implementation="org.apache.maven.plugins.shade.resource.ManifestResourceTransformer">
                                    <mainClass>Main</mainClass>
                                </transformer>
                            </transformers>
                            <finalName>app</finalName>
                        </configuration>
                    </execution>
                </executions>
            </plugin>
        </plugins>
    </build>
</project>
EOF

cat > producer_java_1/Dockerfile <<'EOF'
FROM maven:3.9.9-eclipse-temurin-17 AS build
WORKDIR /app
COPY pom.xml .
COPY src ./src
RUN mvn -q -DskipTests package

FROM eclipse-temurin:17-jre
WORKDIR /app
COPY --from=build /app/target/app.jar app.jar
CMD ["java", "-jar", "app.jar"]
EOF

cat > producer_java_1/src/main/java/Main.java <<'EOF'
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import com.rabbitmq.client.MessageProperties;
import java.net.InetAddress;
import java.nio.charset.StandardCharsets;
import java.time.Instant;

public class Main {
    public static void main(String[] args) throws Exception {
        String host = env("RABBITMQ_HOST", "rabbitmq");
        int port = Integer.parseInt(env("RABBITMQ_PORT", "5672"));
        String user = env("RABBITMQ_USER", "software3");
        String pass = env("RABBITMQ_PASS", "Software3Rabbit2026!");
        String exchange = env("RABBITMQ_EXCHANGE", "workshop.events");
        String appName = env("APP_NAME", "producer_java_1");
        String language = env("LANGUAGE", "java");
        int interval = Integer.parseInt(env("INTERVAL_SECONDS", "3"));
        String hostName = InetAddress.getLocalHost().getHostName();
        int counter = 1;

        while (true) {
            try {
                ConnectionFactory factory = new ConnectionFactory();
                factory.setHost(host);
                factory.setPort(port);
                factory.setUsername(user);
                factory.setPassword(pass);
                factory.setRequestedHeartbeat(30);

                try (Connection connection = factory.newConnection();
                     Channel channel = connection.createChannel()) {

                    channel.exchangeDeclare(exchange, "fanout", true);
                    System.out.println("[" + appName + "] Conectado a RabbitMQ");

                    while (true) {
                        String body = "{"
                                + "\"producer\":\"" + appName + "\","
                                + "\"language\":\"" + language + "\","
                                + "\"sequence\":" + counter + ","
                                + "\"timestamp\":\"" + Instant.now().toString() + "\","
                                + "\"host\":\"" + hostName + "\","
                                + "\"message\":\"Evento generado por " + appName + " #" + counter + "\""
                                + "}";

                        channel.basicPublish(exchange, "", MessageProperties.PERSISTENT_TEXT_PLAIN, body.getBytes(StandardCharsets.UTF_8));
                        System.out.println("[" + appName + "] Publicado -> " + body);
                        counter++;
                        Thread.sleep(interval * 1000L);
                    }
                }
            } catch (Exception e) {
                System.out.println("[" + appName + "] Error: " + e.getMessage() + ". Reintentando en 5s...");
                Thread.sleep(5000);
            }
        }
    }

    private static String env(String key, String def) {
        String value = System.getenv(key);
        return value == null || value.isBlank() ? def : value;
    }
}
EOF

# Java consumer
cat > consumer_java_1/pom.xml <<'EOF'
<project xmlns="http://maven.apache.org/POM/4.0.0"
         xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
         xsi:schemaLocation="http://maven.apache.org/POM/4.0.0 http://maven.apache.org/xsd/maven-4.0.0.xsd">
    <modelVersion>4.0.0</modelVersion>
    <groupId>com.software3</groupId>
    <artifactId>consumer-java-1</artifactId>
    <version>1.0.0</version>
    <properties>
        <maven.compiler.source>17</maven.compiler.source>
        <maven.compiler.target>17</maven.compiler.target>
        <project.build.sourceEncoding>UTF-8</project.build.sourceEncoding>
    </properties>
    <dependencies>
        <dependency>
            <groupId>com.rabbitmq</groupId>
            <artifactId>amqp-client</artifactId>
            <version>5.21.0</version>
        </dependency>
    </dependencies>
    <build>
        <plugins>
            <plugin>
                <groupId>org.apache.maven.plugins</groupId>
                <artifactId>maven-shade-plugin</artifactId>
                <version>3.5.1</version>
                <executions>
                    <execution>
                        <phase>package</phase>
                        <goals><goal>shade</goal></goals>
                        <configuration>
                            <transformers>
                                <transformer implementation="org.apache.maven.plugins.shade.resource.ManifestResourceTransformer">
                                    <mainClass>Main</mainClass>
                                </transformer>
                            </transformers>
                            <finalName>app</finalName>
                        </configuration>
                    </execution>
                </executions>
            </plugin>
        </plugins>
    </build>
</project>
EOF

cat > consumer_java_1/Dockerfile <<'EOF'
FROM maven:3.9.9-eclipse-temurin-17 AS build
WORKDIR /app
COPY pom.xml .
COPY src ./src
RUN mvn -q -DskipTests package

FROM eclipse-temurin:17-jre
WORKDIR /app
COPY --from=build /app/target/app.jar app.jar
CMD ["java", "-jar", "app.jar"]
EOF

cat > consumer_java_1/src/main/java/Main.java <<'EOF'
import com.rabbitmq.client.*;
import java.nio.charset.StandardCharsets;

public class Main {
    public static void main(String[] args) throws Exception {
        String host = env("RABBITMQ_HOST", "rabbitmq");
        int port = Integer.parseInt(env("RABBITMQ_PORT", "5672"));
        String user = env("RABBITMQ_USER", "software3");
        String pass = env("RABBITMQ_PASS", "Software3Rabbit2026!");
        String exchange = env("RABBITMQ_EXCHANGE", "workshop.events");
        String appName = env("APP_NAME", "consumer_java_1");
        String queueName = env("QUEUE_NAME", "q.consumer_java_1");

        while (true) {
            try {
                ConnectionFactory factory = new ConnectionFactory();
                factory.setHost(host);
                factory.setPort(port);
                factory.setUsername(user);
                factory.setPassword(pass);
                factory.setRequestedHeartbeat(30);

                Connection connection = factory.newConnection();
                Channel channel = connection.createChannel();

                channel.exchangeDeclare(exchange, BuiltinExchangeType.FANOUT, true);
                channel.queueDeclare(queueName, true, false, false, null);
                channel.queueBind(queueName, exchange, "");
                channel.basicQos(1);

                System.out.println("[" + appName + "] Conectado. Cola=" + queueName + ", exchange=" + exchange);

                DeliverCallback deliverCallback = (consumerTag, delivery) -> {
                    String body = new String(delivery.getBody(), StandardCharsets.UTF_8);
                    System.out.println("[" + appName + "] Recibido -> " + body);
                    channel.basicAck(delivery.getEnvelope().getDeliveryTag(), false);
                };

                channel.basicConsume(queueName, false, deliverCallback, consumerTag -> {});
                while (true) Thread.sleep(1000);
            } catch (Exception e) {
                System.out.println("[" + appName + "] Error: " + e.getMessage() + ". Reintentando en 5s...");
                Thread.sleep(5000);
            }
        }
    }

    private static String env(String key, String def) {
        String value = System.getenv(key);
        return value == null || value.isBlank() ? def : value;
    }
}
EOF

echo "Escenario 3 - nodo 1 creado en: $BASE"
echo "Revisa .env y confirma que RABBITMQ_HOST sea la IP real del broker."
echo "Luego:"
echo "  cd $BASE"
echo "  docker compose up --build -d"
