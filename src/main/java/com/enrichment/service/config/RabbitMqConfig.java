package com.enrichment.service.config;

import lombok.Getter;
import lombok.RequiredArgsConstructor;
import lombok.Setter;
import org.springframework.amqp.core.*;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.amqp.support.converter.DefaultJacksonJavaTypeMapper;
import org.springframework.amqp.support.converter.JacksonJsonMessageConverter;
import org.springframework.amqp.support.converter.MessageConverter;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Declares the topology used by the service:
 *
 * <pre>
 * enrichment.input.exchange --(enrichment.input)--> enrichment.input.queue
 *                                                        | (on failure, after retries exhausted)
 *                                                        v
 * enrichment.input.exchange.dlx --(enrichment.input.dlq)--> enrichment.input.queue.dlq
 *
 * enrichment.output.exchange --(enrichment.output)--> (consumed by other systems)
 * </pre>
 */
@Configuration
@EnableConfigurationProperties(RabbitMqConfig.RabbitProperties.class)
@RequiredArgsConstructor
public class RabbitMqConfig {

    private final RabbitProperties properties;

    // ---------- Input side (consumed by this service) ----------

    @Bean
    public DirectExchange inputExchange() {
        return new DirectExchange(properties.getInputExchange(), true, false);
    }

    @Bean
    public Queue inputQueue() {
        return QueueBuilder.durable(properties.getInputQueue())
                .withArgument("x-dead-letter-exchange", properties.getInputDlx())
                .withArgument("x-dead-letter-routing-key", properties.getInputDlqRoutingKey())
                .build();
    }

    @Bean
    public Binding inputBinding() {
        return BindingBuilder.bind(inputQueue())
                .to(inputExchange())
                .with(properties.getInputRoutingKey());
    }

    // ---------- Dead-letter side ----------

    @Bean
    public DirectExchange inputDlx() {
        return new DirectExchange(properties.getInputDlx(), true, false);
    }

    @Bean
    public Queue inputDlq() {
        return QueueBuilder.durable(properties.getInputDlq()).build();
    }

    @Bean
    public Binding inputDlqBinding() {
        return BindingBuilder.bind(inputDlq())
                .to(inputDlx())
                .with(properties.getInputDlqRoutingKey());
    }

    // ---------- Output side (published by this service) ----------

    @Bean
    public DirectExchange outputExchange() {
        return new DirectExchange(properties.getOutputExchange(), true, false);
    }

    @Bean
    public Queue outputQueue() {
        return QueueBuilder.durable("enrichment.output.queue")
                .build();
    }

    @Bean
    public Binding outputBinding() {
        return BindingBuilder.bind(outputQueue())
                .to(outputExchange())
                .with(properties.getOutputRoutingKey());
    }

    // ---------- Common infrastructure ----------

    @Bean
    public MessageConverter jsonMessageConverter() {
        JacksonJsonMessageConverter converter = new JacksonJsonMessageConverter();

        DefaultJacksonJavaTypeMapper typeMapper = new DefaultJacksonJavaTypeMapper();
        typeMapper.addTrustedPackages("com.enrichment.service.dto");

        converter.setJavaTypeMapper(typeMapper);

        return converter;
    }

    @Bean
    public RabbitTemplate rabbitTemplate(ConnectionFactory connectionFactory, MessageConverter converter) {
        RabbitTemplate template = new RabbitTemplate(connectionFactory);
        template.setMessageConverter(converter);
        template.setExchange(properties.getOutputExchange());
        template.setRoutingKey(properties.getOutputRoutingKey());
        return template;
    }

    @Getter
    @Setter
    @ConfigurationProperties(prefix = "app.rabbitmq")
    public static class RabbitProperties {
        private String inputExchange = "enrichment.input.exchange";
        private String inputQueue = "enrichment.input.queue";
        private String inputRoutingKey = "enrichment.input";

        private String inputDlx = "enrichment.input.exchange.dlx";
        private String inputDlq = "enrichment.input.queue.dlq";
        private String inputDlqRoutingKey = "enrichment.input.dlq";

        private String outputExchange = "enrichment.output.exchange";
        private String outputRoutingKey = "enrichment.output";
    }
}
