#!/usr/bin/env bash
set -euo pipefail

BASE="/opt/tallerRabbitmq"
mkdir -p "$BASE"
cd "$BASE"

echo "Creando estructura del Escenario 1 centralizado en $BASE ..."

mkdir -p \
  producer_py_1 \
  producer_py_2 \
  producer_java_1/src/main/java \
  producer_cpp_1 \
  consumer_py_1 \
  consumer_java_1/src/main/java \
  consumer_java_2/src/main/java \
  consumer_cpp_1

# =========================
# .env
# =========================
cat > .env <<'EOF'
RABBITMQ_HOST=rabbitmq
RABBITMQ_PORT=5672
RABBITMQ_USER=software3
RABBITMQ_PASS=Software3Rabbit2026!
RABBITMQ_EXCHANGE=workshop.events
EOF

# =========================
# docker-compose.yml
# =========================
cat > docker-compose.yml <<'EOF'
services:
  rabbitmq:
    image: rabbitmq:3-management
    container_name: rabbitmq
    hostname: rabbitmq
    restart: unless-stopped
    env_file:
      - .env
    environment:
      RABBITMQ_DEFAULT_USER: ${RABBITMQ_USER}
      RABBITMQ_DEFAULT_PASS: ${RABBITMQ_PASS}
    ports:
      - "5672:5672"
      - "15672:15672"
    healthcheck:
      test: ["CMD", "rabbitmq-diagnostics", "-q", "ping"]
      interval: 10s
      timeout: 5s
      retries: 10

  producer_py_1:
    build: ./producer_py_1
    container_name: producer_py_1
    restart: unless-stopped
    env_file:
      - .env
    environment:
      APP_NAME: producer_py_1
      LANGUAGE: python
      INTERVAL_SECONDS: 2
    depends_on:
      rabbitmq:
        condition: service_healthy

  producer_py_2:
    build: ./producer_py_2
    container_name: producer_py_2
    restart: unless-stopped
    env_file:
      - .env
    environment:
      APP_NAME: producer_py_2
      LANGUAGE: python
      INTERVAL_SECONDS: 4
    depends_on:
      rabbitmq:
        condition: service_healthy

  producer_java_1:
    build: ./producer_java_1
    container_name: producer_java_1
    restart: unless-stopped
    env_file:
      - .env
    environment:
      APP_NAME: producer_java_1
      LANGUAGE: java
      INTERVAL_SECONDS: 3
    depends_on:
      rabbitmq:
        condition: service_healthy

  producer_cpp_1:
    build: ./producer_cpp_1
    container_name: producer_cpp_1
    restart: unless-stopped
    env_file:
      - .env
    environment:
      APP_NAME: producer_cpp_1
      LANGUAGE: cpp
      INTERVAL_SECONDS: 5
    depends_on:
      rabbitmq:
        condition: service_healthy

  consumer_py_1:
    build: ./consumer_py_1
    container_name: consumer_py_1
    restart: unless-stopped
    env_file:
      - .env
    environment:
      APP_NAME: consumer_py_1
      LANGUAGE: python
      QUEUE_NAME: q.consumer_py_1
    depends_on:
      rabbitmq:
        condition: service_healthy

  consumer_java_1:
    build: ./consumer_java_1
    container_name: consumer_java_1
    restart: unless-stopped
    env_file:
      - .env
    environment:
      APP_NAME: consumer_java_1
      LANGUAGE: java
      QUEUE_NAME: q.consumer_java_1
    depends_on:
      rabbitmq:
        condition: service_healthy

  consumer_java_2:
    build: ./consumer_java_2
    container_name: consumer_java_2
    restart: unless-stopped
    env_file:
      - .env
    environment:
      APP_NAME: consumer_java_2
      LANGUAGE: java
      QUEUE_NAME: q.consumer_java_2
    depends_on:
      rabbitmq:
        condition: service_healthy

  consumer_cpp_1:
    build: ./consumer_cpp_1
    container_name: consumer_cpp_1
    restart: unless-stopped
    env_file:
      - .env
    environment:
      APP_NAME: consumer_cpp_1
      LANGUAGE: cpp
      QUEUE_NAME: q.consumer_cpp_1
    depends_on:
      rabbitmq:
        condition: service_healthy
EOF

# =========================
# Python producer (mismo código para producer_py_1 y producer_py_2)
# =========================
for dir in producer_py_1 producer_py_2; do
  cat > "$dir/requirements.txt" <<'EOF'
pika==1.3.2
EOF

  cat > "$dir/Dockerfile" <<'EOF'
FROM python:3.11-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY producer.py .

CMD ["python", "producer.py"]
EOF

  cat > "$dir/producer.py" <<'EOF'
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
EOF
done

# =========================
# Python consumer
# =========================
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
EOF

# =========================
# Java producer
# =========================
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

                        channel.basicPublish(
                                exchange,
                                "",
                                MessageProperties.PERSISTENT_TEXT_PLAIN,
                                body.getBytes(StandardCharsets.UTF_8)
                        );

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

# =========================
# Java consumers (mismo código para consumer_java_1 y consumer_java_2)
# =========================
for dir in consumer_java_1 consumer_java_2; do
  ARTIFACT=$(basename "$dir")

  cat > "$dir/pom.xml" <<EOF
<project xmlns="http://maven.apache.org/POM/4.0.0"
         xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
         xsi:schemaLocation="http://maven.apache.org/POM/4.0.0 http://maven.apache.org/xsd/maven-4.0.0.xsd">
    <modelVersion>4.0.0</modelVersion>
    <groupId>com.software3</groupId>
    <artifactId>${ARTIFACT}</artifactId>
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

  cat > "$dir/Dockerfile" <<'EOF'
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

  cat > "$dir/src/main/java/Main.java" <<'EOF'
import com.rabbitmq.client.*;

import java.nio.charset.StandardCharsets;

public class Main {
    public static void main(String[] args) throws Exception {
        String host = env("RABBITMQ_HOST", "rabbitmq");
        int port = Integer.parseInt(env("RABBITMQ_PORT", "5672"));
        String user = env("RABBITMQ_USER", "software3");
        String pass = env("RABBITMQ_PASS", "Software3Rabbit2026!");
        String exchange = env("RABBITMQ_EXCHANGE", "workshop.events");
        String appName = env("APP_NAME", "consumer_java");
        String queueName = env("QUEUE_NAME", "q.consumer_java");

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

                CancelCallback cancelCallback = consumerTag -> {
                    System.out.println("[" + appName + "] Consumo cancelado: " + consumerTag);
                };

                channel.basicConsume(queueName, false, deliverCallback, cancelCallback);

                while (true) {
                    Thread.sleep(1000);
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
done

# =========================
# C++ producer
# =========================
cat > producer_cpp_1/Dockerfile <<'EOF'
FROM ubuntu:22.04

RUN apt-get update && apt-get install -y \
    g++ \
    make \
    librabbitmq-dev \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY main.cpp .
RUN g++ -std=c++17 -O2 -o app main.cpp -lrabbitmq

CMD ["./app"]
EOF

cat > producer_cpp_1/main.cpp <<'EOF'
#include <amqp.h>
#include <amqp_tcp_socket.h>
#include <unistd.h>

#include <chrono>
#include <cstdlib>
#include <ctime>
#include <iomanip>
#include <iostream>
#include <sstream>
#include <string>
#include <thread>

std::string env_or(const char* key, const char* def) {
    const char* value = std::getenv(key);
    return value ? std::string(value) : std::string(def);
}

bool check_rpc(amqp_connection_state_t conn, const std::string& where) {
    amqp_rpc_reply_t r = amqp_get_rpc_reply(conn);
    if (r.reply_type == AMQP_RESPONSE_NORMAL) return true;
    std::cerr << "[" << where << "] Error RPC" << std::endl;
    return false;
}

std::string now_iso() {
    auto now = std::chrono::system_clock::now();
    std::time_t t = std::chrono::system_clock::to_time_t(now);
    std::tm tm = *gmtime(&t);
    std::ostringstream oss;
    oss << std::put_time(&tm, "%FT%TZ");
    return oss.str();
}

amqp_connection_state_t connect_to_broker(
    const std::string& host,
    int port,
    const std::string& user,
    const std::string& pass,
    const std::string& exchange,
    const std::string& appName
) {
    amqp_connection_state_t conn = amqp_new_connection();
    amqp_socket_t* socket = amqp_tcp_socket_new(conn);
    if (!socket) {
        std::cerr << "[" << appName << "] No se pudo crear socket" << std::endl;
        amqp_destroy_connection(conn);
        return nullptr;
    }

    if (amqp_socket_open(socket, host.c_str(), port)) {
        std::cerr << "[" << appName << "] No se pudo abrir conexión TCP" << std::endl;
        amqp_destroy_connection(conn);
        return nullptr;
    }

    amqp_rpc_reply_t login_reply = amqp_login(
        conn, "/", 0, 131072, 30, AMQP_SASL_METHOD_PLAIN,
        user.c_str(), pass.c_str()
    );

    if (login_reply.reply_type != AMQP_RESPONSE_NORMAL) {
        std::cerr << "[" << appName << "] Falló login AMQP" << std::endl;
        amqp_destroy_connection(conn);
        return nullptr;
    }

    amqp_channel_open(conn, 1);
    if (!check_rpc(conn, appName + " channel_open")) {
        amqp_destroy_connection(conn);
        return nullptr;
    }

    amqp_exchange_declare(
        conn,
        1,
        amqp_cstring_bytes(exchange.c_str()),
        amqp_cstring_bytes("fanout"),
        0,
        1,
        0,
        0,
        amqp_empty_table
    );

    if (!check_rpc(conn, appName + " exchange_declare")) {
        amqp_destroy_connection(conn);
        return nullptr;
    }

    std::cout << "[" << appName << "] Conectado a RabbitMQ" << std::endl;
    return conn;
}

int main() {
    std::string host = env_or("RABBITMQ_HOST", "rabbitmq");
    int port = std::stoi(env_or("RABBITMQ_PORT", "5672"));
    std::string user = env_or("RABBITMQ_USER", "software3");
    std::string pass = env_or("RABBITMQ_PASS", "Software3Rabbit2026!");
    std::string exchange = env_or("RABBITMQ_EXCHANGE", "workshop.events");
    std::string appName = env_or("APP_NAME", "producer_cpp_1");
    std::string language = env_or("LANGUAGE", "cpp");
    int interval = std::stoi(env_or("INTERVAL_SECONDS", "5"));

    char hostName[256];
    gethostname(hostName, sizeof(hostName));

    int counter = 1;

    while (true) {
        amqp_connection_state_t conn = connect_to_broker(host, port, user, pass, exchange, appName);
        if (!conn) {
            std::cerr << "[" << appName << "] Reintentando en 5s..." << std::endl;
            std::this_thread::sleep_for(std::chrono::seconds(5));
            continue;
        }

        while (true) {
            std::ostringstream body;
            body << "{"
                 << "\"producer\":\"" << appName << "\","
                 << "\"language\":\"" << language << "\","
                 << "\"sequence\":" << counter << ","
                 << "\"timestamp\":\"" << now_iso() << "\","
                 << "\"host\":\"" << hostName << "\","
                 << "\"message\":\"Evento generado por " << appName << " #" << counter << "\""
                 << "}";

            amqp_basic_properties_t props;
            props._flags = AMQP_BASIC_CONTENT_TYPE_FLAG | AMQP_BASIC_DELIVERY_MODE_FLAG;
            props.content_type = amqp_cstring_bytes("application/json");
            props.delivery_mode = 2;

            int status = amqp_basic_publish(
                conn,
                1,
                amqp_cstring_bytes(exchange.c_str()),
                amqp_empty_bytes,
                0,
                0,
                &props,
                amqp_cstring_bytes(body.str().c_str())
            );

            if (status < 0) {
                std::cerr << "[" << appName << "] Error publicando. Reconectando..." << std::endl;
                amqp_destroy_connection(conn);
                break;
            }

            std::cout << "[" << appName << "] Publicado -> " << body.str() << std::endl;
            counter++;
            std::this_thread::sleep_for(std::chrono::seconds(interval));
        }

        std::this_thread::sleep_for(std::chrono::seconds(5));
    }

    return 0;
}
EOF

# =========================
# C++ consumer
# =========================
cat > consumer_cpp_1/Dockerfile <<'EOF'
FROM ubuntu:22.04

RUN apt-get update && apt-get install -y \
    g++ \
    make \
    librabbitmq-dev \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY main.cpp .
RUN g++ -std=c++17 -O2 -o app main.cpp -lrabbitmq

CMD ["./app"]
EOF

cat > consumer_cpp_1/main.cpp <<'EOF'
#include <amqp.h>
#include <amqp_tcp_socket.h>

#include <chrono>
#include <cstdlib>
#include <iostream>
#include <string>
#include <thread>

std::string env_or(const char* key, const char* def) {
    const char* value = std::getenv(key);
    return value ? std::string(value) : std::string(def);
}

bool check_rpc(amqp_connection_state_t conn, const std::string& where) {
    amqp_rpc_reply_t r = amqp_get_rpc_reply(conn);
    if (r.reply_type == AMQP_RESPONSE_NORMAL) return true;
    std::cerr << "[" << where << "] Error RPC" << std::endl;
    return false;
}

amqp_connection_state_t connect_to_broker(
    const std::string& host,
    int port,
    const std::string& user,
    const std::string& pass,
    const std::string& exchange,
    const std::string& queue,
    const std::string& appName
) {
    amqp_connection_state_t conn = amqp_new_connection();
    amqp_socket_t* socket = amqp_tcp_socket_new(conn);
    if (!socket) {
        std::cerr << "[" << appName << "] No se pudo crear socket" << std::endl;
        amqp_destroy_connection(conn);
        return nullptr;
    }

    if (amqp_socket_open(socket, host.c_str(), port)) {
        std::cerr << "[" << appName << "] No se pudo abrir conexión TCP" << std::endl;
        amqp_destroy_connection(conn);
        return nullptr;
    }

    amqp_rpc_reply_t login_reply = amqp_login(
        conn, "/", 0, 131072, 30, AMQP_SASL_METHOD_PLAIN,
        user.c_str(), pass.c_str()
    );

    if (login_reply.reply_type != AMQP_RESPONSE_NORMAL) {
        std::cerr << "[" << appName << "] Falló login AMQP" << std::endl;
        amqp_destroy_connection(conn);
        return nullptr;
    }

    amqp_channel_open(conn, 1);
    if (!check_rpc(conn, appName + " channel_open")) {
        amqp_destroy_connection(conn);
        return nullptr;
    }

    amqp_exchange_declare(
        conn,
        1,
        amqp_cstring_bytes(exchange.c_str()),
        amqp_cstring_bytes("fanout"),
        0,
        1,
        0,
        0,
        amqp_empty_table
    );
    if (!check_rpc(conn, appName + " exchange_declare")) {
        amqp_destroy_connection(conn);
        return nullptr;
    }

    amqp_queue_declare(
        conn,
        1,
        amqp_cstring_bytes(queue.c_str()),
        0,
        1,
        0,
        0,
        amqp_empty_table
    );
    if (!check_rpc(conn, appName + " queue_declare")) {
        amqp_destroy_connection(conn);
        return nullptr;
    }

    amqp_queue_bind(
        conn,
        1,
        amqp_cstring_bytes(queue.c_str()),
        amqp_cstring_bytes(exchange.c_str()),
        amqp_empty_bytes,
        amqp_empty_table
    );
    if (!check_rpc(conn, appName + " queue_bind")) {
        amqp_destroy_connection(conn);
        return nullptr;
    }

    amqp_basic_qos(conn, 1, 0, 1, 0);
    check_rpc(conn, appName + " basic_qos");

    amqp_basic_consume(
        conn,
        1,
        amqp_cstring_bytes(queue.c_str()),
        amqp_empty_bytes,
        0,
        0,
        0,
        amqp_empty_table
    );
    if (!check_rpc(conn, appName + " basic_consume")) {
        amqp_destroy_connection(conn);
        return nullptr;
    }

    std::cout << "[" << appName << "] Conectado. Cola=" << queue << ", exchange=" << exchange << std::endl;
    return conn;
}

int main() {
    std::string host = env_or("RABBITMQ_HOST", "rabbitmq");
    int port = std::stoi(env_or("RABBITMQ_PORT", "5672"));
    std::string user = env_or("RABBITMQ_USER", "software3");
    std::string pass = env_or("RABBITMQ_PASS", "Software3Rabbit2026!");
    std::string exchange = env_or("RABBITMQ_EXCHANGE", "workshop.events");
    std::string queue = env_or("QUEUE_NAME", "q.consumer_cpp_1");
    std::string appName = env_or("APP_NAME", "consumer_cpp_1");

    while (true) {
        amqp_connection_state_t conn = connect_to_broker(host, port, user, pass, exchange, queue, appName);
        if (!conn) {
            std::cerr << "[" << appName << "] Reintentando en 5s..." << std::endl;
            std::this_thread::sleep_for(std::chrono::seconds(5));
            continue;
        }

        while (true) {
            amqp_envelope_t envelope;
            amqp_maybe_release_buffers(conn);
            amqp_rpc_reply_t res = amqp_consume_message(conn, &envelope, nullptr, 0);

            if (res.reply_type != AMQP_RESPONSE_NORMAL) {
                std::cerr << "[" << appName << "] Error consumiendo. Reconectando..." << std::endl;
                amqp_destroy_connection(conn);
                break;
            }

            std::string body(
                static_cast<char*>(envelope.message.body.bytes),
                envelope.message.body.len
            );

            std::cout << "[" << appName << "] Recibido -> " << body << std::endl;
            amqp_basic_ack(conn, 1, envelope.delivery_tag, 0);
            amqp_destroy_envelope(&envelope);
        }

        std::this_thread::sleep_for(std::chrono::seconds(5));
    }

    return 0;
}
EOF

echo "Estructura creada correctamente en $BASE"
echo "Ahora puedes ejecutar:"
echo "  cd $BASE"
echo "  docker compose up --build -d"
