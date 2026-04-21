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
