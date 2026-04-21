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
