package com.enrichment.service.config;

import lombok.Getter;
import lombok.Setter;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.client.ClientHttpRequestFactory;
import org.springframework.web.client.RestClient;

import java.time.Duration;

@Configuration
@EnableConfigurationProperties(ExternalApiConfig.ExternalApiProperties.class)
public class ExternalApiConfig {

    @Bean
    public RestClient enrichmentRestClient(ExternalApiProperties properties) {
        return RestClient.builder()
                .baseUrl(properties.getBaseUrl())
                .requestFactory(clientRequestFactory(properties))
                .build();
    }

    private ClientHttpRequestFactory clientRequestFactory(ExternalApiProperties properties) {
        var factory = new org.springframework.http.client.SimpleClientHttpRequestFactory();
        factory.setConnectTimeout((int) properties.getConnectTimeout().toMillis());
        factory.setReadTimeout((int) properties.getReadTimeout().toMillis());
        return factory;
    }

    @Getter
    @Setter
    @ConfigurationProperties(prefix = "app.external-api")
    public static class ExternalApiProperties {
        /** Base URL of the external enrichment service. */
        private String baseUrl = "http://localhost:9090";
        /** Path used to enrich a user/action pair. */
        private String enrichPath = "/api/enrich";
        private Duration connectTimeout = Duration.ofSeconds(3);
        private Duration readTimeout = Duration.ofSeconds(5);
        private int maxRetries = 3;
        private Duration retryBackoff = Duration.ofMillis(200);
    }
}
