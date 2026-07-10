package com.enrichment.service.integration;

import com.enrichment.service.dto.IncomingMessage;
import com.enrichment.service.dto.OutgoingMessage;
import com.enrichment.service.repository.ResultRepository;
import com.github.tomakehurst.wiremock.WireMockServer;
import com.github.tomakehurst.wiremock.client.WireMock;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.amqp.core.Binding;
import org.springframework.amqp.core.BindingBuilder;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.core.QueueBuilder;
import org.springframework.amqp.rabbit.core.RabbitAdmin;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.containers.RabbitMQContainer;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.time.Duration;
import java.time.LocalDateTime;
import java.util.UUID;

import static com.github.tomakehurst.wiremock.client.WireMock.okJson;
import static com.github.tomakehurst.wiremock.client.WireMock.post;
import static com.github.tomakehurst.wiremock.client.WireMock.urlEqualTo;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * End-to-end test: publishes a message onto the real input exchange (backed
 * by a Testcontainers RabbitMQ broker), lets the application consume it,
 * call a WireMock-stubbed external API, persist to a Testcontainers
 * PostgreSQL instance, and verifies both the DB row and the outgoing
 * RabbitMQ message.
 */
@Testcontainers
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE)
class EnrichmentFlowIntegrationTest {

    static final PostgreSQLContainer<?> POSTGRES =
            new PostgreSQLContainer<>("postgres:16-alpine")
                    .withDatabaseName("enrichment")
                    .withUsername("enrichment")
                    .withPassword("enrichment");

    static final RabbitMQContainer RABBIT =
            new RabbitMQContainer("rabbitmq:3.13-management-alpine");

    static WireMockServer wireMockServer;

    static {
        POSTGRES.start();
        RABBIT.start();
        wireMockServer = new WireMockServer(0);
        wireMockServer.start();
    }

    @DynamicPropertySource
    static void registerProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
        registry.add("spring.datasource.username", POSTGRES::getUsername);
        registry.add("spring.datasource.password", POSTGRES::getPassword);

        registry.add("spring.rabbitmq.host", RABBIT::getHost);
        registry.add("spring.rabbitmq.port", RABBIT::getAmqpPort);
        registry.add("spring.rabbitmq.username", () -> "guest");
        registry.add("spring.rabbitmq.password", () -> "guest");

        registry.add("app.external-api.base-url", () -> "http://localhost:" + wireMockServer.port());
    }

    @AfterAll
    static void tearDown() {
        wireMockServer.stop();
    }

    @Autowired
    RabbitTemplate rabbitTemplate;

    @Autowired
    RabbitAdmin rabbitAdmin;

    @Autowired
    ResultRepository resultRepository;

    @org.springframework.beans.factory.annotation.Value("${app.rabbitmq.input-exchange}")
    String inputExchange;

    @org.springframework.beans.factory.annotation.Value("${app.rabbitmq.input-routing-key}")
    String inputRoutingKey;

    @org.springframework.beans.factory.annotation.Value("${app.rabbitmq.output-exchange}")
    String outputExchange;

    @org.springframework.beans.factory.annotation.Value("${app.rabbitmq.output-routing-key}")
    String outputRoutingKey;

    @Test
    void fullFlow_incomingMessage_isEnrichedPersistedAndPublished() {
        UUID messageId = UUID.randomUUID();
        Long userId = 12345678L;

        WireMock.configureFor("localhost", wireMockServer.port());
        wireMockServer.stubFor(post(urlEqualTo("/api/enrich"))
                .willReturn(okJson("{\"userId\":" + userId + ",\"result\":true}")));

        // Temporary queue bound to the output exchange so the test can observe
        // what the service publishes, mirroring a downstream consumer system.
        Queue testOutputQueue = QueueBuilder.durable("test.output.queue." + messageId).autoDelete().build();
        Binding testBinding = BindingBuilder.bind(testOutputQueue).to(new org.springframework.amqp.core.DirectExchange(outputExchange))
                .with(outputRoutingKey);
        rabbitAdmin.declareQueue(testOutputQueue);
        rabbitAdmin.declareBinding(testBinding);

        IncomingMessage incoming = new IncomingMessage(messageId, userId, "request", LocalDateTime.now());
        rabbitTemplate.convertAndSend(inputExchange, inputRoutingKey, incoming);

        await().atMost(Duration.ofSeconds(10)).untilAsserted(() ->
                assertThat(resultRepository.findByMessageId(messageId)).isPresent()
        );

        var savedRow = resultRepository.findByMessageId(messageId).orElseThrow();
        assertThat(savedRow.getUserId()).isEqualTo(userId);
        assertThat(savedRow.isResult()).isTrue();
        assertThat(savedRow.getAction()).isEqualTo("request");

        OutgoingMessage outgoing = (OutgoingMessage) rabbitTemplate.receiveAndConvert(
                testOutputQueue.getName(), 5000);
        assertThat(outgoing).isNotNull();
        assertThat(outgoing.messageId()).isEqualTo(messageId);
        assertThat(outgoing.result()).isTrue();
    }
}
