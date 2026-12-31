package com.example.webflux.config;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.Test;
import org.springframework.http.HttpStatus;
import org.springframework.mock.http.server.reactive.MockServerHttpRequest;
import org.springframework.mock.web.server.MockServerWebExchange;

import reactor.core.publisher.Mono;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

class EgovMcpShutdownFilterTest {

    private final EgovMcpShutdownFilter filter = new EgovMcpShutdownFilter("/custom");

    @Test
    void shutdownStillAcceptsSessionDeletesUntilLastStreamEnds() throws Exception {
        var first = openStream();
        var second = openStream();
        var shutdown = CompletableFuture.runAsync(filter::drain);
        try {
            await().atMost(2, TimeUnit.SECONDS).until(() ->
                    status(MockServerHttpRequest.post("/custom").build()) == HttpStatus.SERVICE_UNAVAILABLE);
            assertThat(status(MockServerHttpRequest.get("/custom").build())).isEqualTo(HttpStatus.SERVICE_UNAVAILABLE);
            assertThat(status(MockServerHttpRequest.delete("/custom").header("Mcp-Session-Id", "one").build()))
                    .isEqualTo(HttpStatus.OK);
            first.dispose();
            assertThat(shutdown).isNotDone();
            assertThat(status(MockServerHttpRequest.post("/custom").header("Mcp-Session-Id", "two").build()))
                    .isEqualTo(HttpStatus.OK);
        } finally {
            first.dispose();
            second.dispose();
        }
        shutdown.get(2, TimeUnit.SECONDS);
    }

    @Test
    void unrelatedRequestsAndFinishedStreamsDoNotHoldPortOpen() throws Exception {
        var other = filter.filter(MockServerWebExchange.from(MockServerHttpRequest.get("/other")),
                exchange -> Mono.never()).subscribe();
        try {
            assertThat(status(MockServerHttpRequest.get("/custom").build())).isEqualTo(HttpStatus.OK);
            CompletableFuture.runAsync(filter::drain).get(2, TimeUnit.SECONDS);
            assertThat(status(MockServerHttpRequest.get("/other").build())).isEqualTo(HttpStatus.OK);
        } finally {
            other.dispose();
        }
    }

    private reactor.core.Disposable openStream() {
        return filter.filter(MockServerWebExchange.from(MockServerHttpRequest.get("/custom")),
                exchange -> Mono.never()).subscribe();
    }

    private org.springframework.http.HttpStatusCode status(MockServerHttpRequest request) {
        var exchange = MockServerWebExchange.from(request);
        filter.filter(exchange, current -> {
            current.getResponse().setStatusCode(HttpStatus.OK);
            return current.getResponse().setComplete();
        }).block();
        return exchange.getResponse().getStatusCode();
    }
}
