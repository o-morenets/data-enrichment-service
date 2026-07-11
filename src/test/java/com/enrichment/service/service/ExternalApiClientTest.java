package com.enrichment.service.service;

import com.enrichment.service.config.ExternalApiConfig.ExternalApiProperties;
import com.enrichment.service.exception.EnrichmentException;
import com.enrichment.service.exception.TransientEnrichmentException;
import com.github.tomakehurst.wiremock.WireMockServer;
import com.github.tomakehurst.wiremock.client.WireMock;
import com.github.tomakehurst.wiremock.stubbing.Scenario;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.http.client.SimpleClientHttpRequestFactory;
import org.springframework.web.client.RestClient;

import java.time.Duration;

import static com.github.tomakehurst.wiremock.client.WireMock.*;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ExternalApiClientTest {

    private WireMockServer wireMockServer;
    private ExternalApiClient client;

    @BeforeEach
    void setUp() {
        wireMockServer = new WireMockServer(0);
        wireMockServer.start();
        WireMock.configureFor("localhost", wireMockServer.port());

        ExternalApiProperties properties = new ExternalApiProperties();
        properties.setBaseUrl("http://localhost:" + wireMockServer.port());
        properties.setEnrichPath("/api/enrich");
        properties.setMaxRetries(3);
        properties.setRetryBackoff(Duration.ofMillis(10));

        RestClient restClient = RestClient.builder()
                .baseUrl(properties.getBaseUrl())
                .requestFactory(new SimpleClientHttpRequestFactory())
                .build();
        client = new ExternalApiClient(restClient, properties);
    }

    @AfterEach
    void tearDown() {
        wireMockServer.stop();
    }

    @Test
    void enrich_successOnFirstAttempt_returnsResponse() {
        stubFor(post(urlEqualTo("/api/enrich"))
                .willReturn(okJson("{\"userId\":12345678,\"result\":true}")));

        var response = client.enrich(12345678L, "request");

        assertThat(response.userId()).isEqualTo(12345678L);
        assertThat(response.result()).isTrue();
    }

    @Test
    void enrich_transientFailureThenSuccess_retriesAndSucceeds() {
        stubFor(post(urlEqualTo("/api/enrich"))
                .inScenario("retry")
                .whenScenarioStateIs(Scenario.STARTED)
                .willReturn(aResponse().withStatus(503))
                .willSetStateTo("second"));
        stubFor(post(urlEqualTo("/api/enrich"))
                .inScenario("retry")
                .whenScenarioStateIs("second")
                .willReturn(okJson("{\"userId\":12345678,\"result\":true}")));

        var response = client.enrich(12345678L, "request");

        assertThat(response.result()).isTrue();
        verify(2, postRequestedFor(urlEqualTo("/api/enrich")));
    }

    @Test
    void enrich_repeatedServerErrors_exhaustsRetriesAndThrowsTransient() {
        stubFor(post(urlEqualTo("/api/enrich")).willReturn(aResponse().withStatus(500)));

        assertThatThrownBy(() -> client.enrich(12345678L, "request"))
                .isInstanceOf(TransientEnrichmentException.class);

        verify(3, postRequestedFor(urlEqualTo("/api/enrich")));
    }

    @Test
    void enrich_clientError_failsFastWithoutRetry() {
        stubFor(post(urlEqualTo("/api/enrich")).willReturn(aResponse().withStatus(400)));

        assertThatThrownBy(() -> client.enrich(12345678L, "request"))
                .isInstanceOf(EnrichmentException.class);

        verify(1, postRequestedFor(urlEqualTo("/api/enrich")));
    }
}
