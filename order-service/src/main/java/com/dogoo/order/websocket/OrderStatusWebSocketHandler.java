package com.dogoo.order.websocket;

import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;
import org.springframework.web.socket.CloseStatus;
import org.springframework.web.socket.TextMessage;
import org.springframework.web.socket.WebSocketSession;
import org.springframework.web.socket.handler.TextWebSocketHandler;

import java.io.IOException;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * WebSocket handler để push realtime status về client.
 *
 * URL: ws://localhost:8083/ws/orders/{orderId}
 * Client connect → nhận status update mỗi khi Saga xử lý xong 1 bước.
 *
 * Map<orderId, session> để biết session nào theo dõi order nào.
 */
@Component
@Slf4j
public class OrderStatusWebSocketHandler extends TextWebSocketHandler {

    // orderId → WebSocketSession
    private final Map<String, WebSocketSession> sessions = new ConcurrentHashMap<>();

    @Override
    public void afterConnectionEstablished(WebSocketSession session) {
        String orderId = extractOrderId(session);
        if (orderId != null) {
            sessions.put(orderId, session);
            log.info("[WebSocket] Client connected for orderId={}", orderId);
        }
    }

    @Override
    public void afterConnectionClosed(WebSocketSession session, CloseStatus status) {
        String orderId = extractOrderId(session);
        if (orderId != null) {
            sessions.remove(orderId);
            log.info("[WebSocket] Client disconnected for orderId={}", orderId);
        }
    }

    /**
     * Gửi status update tới client đang theo dõi orderId.
     * Được gọi từ OrderSagaService mỗi khi saga step hoàn thành.
     */
    public void sendStatusUpdate(Long orderId, String status) {
        WebSocketSession session = sessions.get(String.valueOf(orderId));
        if (session != null && session.isOpen()) {
            try {
                String message = String.format(
                        "{\"orderId\": %d, \"status\": \"%s\"}", orderId, status);
                session.sendMessage(new TextMessage(message));
                log.info("[WebSocket] Sent status update orderId={} status={}", orderId, status);
            } catch (IOException e) {
                log.error("[WebSocket] Failed to send message to orderId={}: {}", orderId, e.getMessage());
            }
        }
    }

    private String extractOrderId(WebSocketSession session) {
        // URI: /ws/orders/{orderId}
        String path = session.getUri() != null ? session.getUri().getPath() : null;
        if (path == null) return null;
        String[] parts = path.split("/");
        return parts.length > 0 ? parts[parts.length - 1] : null;
    }
}
