package com.example.webflux.config;

import java.util.concurrent.Phaser;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.event.ContextClosedEvent;
import org.springframework.context.event.EventListener;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ServerWebExchange;
import org.springframework.web.server.WebFilter;
import org.springframework.web.server.WebFilterChain;
import org.springframework.web.util.pattern.PathPattern;
import org.springframework.web.util.pattern.PathPatternParser;

import lombok.extern.slf4j.Slf4j;
import reactor.core.publisher.Mono;

/** Netty가 포트를 닫기 전에 활성 MCP 스트림의 세션 종료 요청을 받습니다. */
@Slf4j
@Component
class EgovMcpShutdownFilter implements WebFilter {

    private final PathPattern endpoint;
    // 종료 전까지 서버가 한 자리를 유지하고, 열린 GET 스트림마다 한 자리씩 사용합니다.
    private final Phaser streams = new Phaser(1);
    private volatile boolean closing;

    EgovMcpShutdownFilter(@Value("${spring.ai.mcp.server.streamable-http.mcp-endpoint:/mcp}") String endpoint) {
        this.endpoint = PathPatternParser.defaultInstance.parse(endpoint);
    }

    @Override
    public Mono<Void> filter(ServerWebExchange exchange, WebFilterChain chain) {
        var request = exchange.getRequest();
        if (!endpoint.matches(request.getPath().pathWithinApplication())) {
            return chain.filter(exchange);
        }
        // 기존 세션의 응답과 DELETE는 허용하되 신규 세션과 스트림은 받지 않습니다.
        boolean stream = request.getMethod() == HttpMethod.GET;
        if (stream && !closing && streams.register() >= 0) {
            return chain.filter(exchange).doFinally(signal -> streams.arriveAndDeregister());
        }
        if (!stream && (!closing || request.getHeaders().containsHeader("Mcp-Session-Id"))) {
            return chain.filter(exchange);
        }
        exchange.getResponse().setStatusCode(HttpStatus.SERVICE_UNAVAILABLE);
        return exchange.getResponse().setComplete();
    }

    @EventListener(ContextClosedEvent.class)
    void drain() {
        closing = true;
        int phase = streams.arriveAndDeregister();
        try {
            streams.awaitAdvanceInterruptibly(phase, 5, TimeUnit.SECONDS);
        } catch (TimeoutException e) {
            log.info("[MCP] 종료 대기 5초 경과, 남은 스트림: {}", streams.getRegisteredParties());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
