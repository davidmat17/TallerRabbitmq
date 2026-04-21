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
