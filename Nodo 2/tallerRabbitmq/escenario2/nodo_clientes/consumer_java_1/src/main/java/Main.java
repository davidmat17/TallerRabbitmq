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
