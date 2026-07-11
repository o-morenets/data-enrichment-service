package com.enrichment.service.loadtest;

import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import com.rabbitmq.client.MessageProperties;
import tools.jackson.databind.ObjectMapper;

import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;

/**
 * NOT part of the automated test suite. Its name deliberately doesn't match
 * Surefire's default test patterns (*Test/*Tests/*TestCase), so `mvn test`
 * skips it automatically. Run it manually, e.g. from IntelliJ
 * (right-click -> Run 'main()'), against a running instance of the service
 * (docker-compose up) to generate load on the input queue.
 *
 * <p>Usage: adjust RATE_PER_SECOND / DURATION_SECONDS below, or pass them as
 * program args: {@code java LoadTestPublisher <ratePerSecond> <durationSeconds>}.
 *
 * <p>While this runs, watch:
 * <ul>
 *   <li>RabbitMQ management UI (<a href="http://localhost:15672">...</a>) — queue depth on
 *       {@code enrichment.input.queue}, consumer utilisation</li>
 *   <li>{@code SELECT count(*) FROM outbox WHERE published_at IS NULL;} —
 *       whether OutboxPublisher is keeping up</li>
 *   <li>{@code /actuator/metrics/hikaricp.connections.active} — DB pool saturation</li>
 * </ul>
 */
public final class LoadTestPublisher {

    private static final String HOST = "localhost";
    private static final int PORT = 5672;
    private static final String EXCHANGE = "enrichment.input.exchange";
    private static final String ROUTING_KEY = "enrichment.input";

    private static final int RATE_PER_SECOND = 20;
    private static final int DURATION_SECONDS = 30;

    private static final DateTimeFormatter TIMESTAMP_FORMAT = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.S");

    public static void main(String[] args) throws Exception {
        int ratePerSecond = args.length > 0 ? Integer.parseInt(args[0]) : RATE_PER_SECOND;
        int durationSeconds = args.length > 1 ? Integer.parseInt(args[1]) : DURATION_SECONDS;

        ObjectMapper objectMapper = new ObjectMapper();
        ConnectionFactory factory = new ConnectionFactory();
        factory.setHost(HOST);
        factory.setPort(PORT);
        factory.setUsername("guest");
        factory.setPassword("guest");

        AtomicLong sent = new AtomicLong();
        long intervalNanos = 1_000_000_000L / ratePerSecond;

        System.out.printf("Publishing at %d msg/sec for %d sec (target total: %d)%n",
                ratePerSecond, durationSeconds, (long) ratePerSecond * durationSeconds);

        try (Connection connection = factory.newConnection();
             Channel channel = connection.createChannel()) {

            long endAt = System.nanoTime() + durationSeconds * 1_000_000_000L;
            long nextTick = System.nanoTime();

            while (System.nanoTime() < endAt) {
                if (System.nanoTime() >= nextTick) {
                    String payload = buildPayload(objectMapper);
                    channel.basicPublish(EXCHANGE, ROUTING_KEY,
                            MessageProperties.PERSISTENT_BASIC, payload.getBytes());
                    long count = sent.incrementAndGet();
                    if (count % 100 == 0) {
                        System.out.println("Sent: " + count);
                    }
                    nextTick += intervalNanos;
                }
            }
        }

        System.out.println("Done. Total sent: " + sent.get());
    }

    private static String buildPayload(ObjectMapper objectMapper) {
        var message = new java.util.LinkedHashMap<String, Object>();
        message.put("messageId", UUID.randomUUID().toString());
        message.put("userId", 10_000_000L + (long) (Math.random() * 90_000_000L));
        message.put("action", "request");
        message.put("timestamp", LocalDateTime.now().format(TIMESTAMP_FORMAT));

        return objectMapper.writeValueAsString(message);
    }
}
