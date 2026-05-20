package com.example.cdcpipeline.order.service;

import com.example.cdcpipeline.common.events.EventTypes;
import com.example.cdcpipeline.common.events.OrderCancelledPayload;
import com.example.cdcpipeline.common.events.OrderCreatedPayload;
import com.example.cdcpipeline.order.domain.Order;
import com.example.cdcpipeline.order.domain.OrderRepository;
import com.example.cdcpipeline.order.outbox.OutboxEventPublisher;
import jakarta.persistence.EntityNotFoundException;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

@Service
@RequiredArgsConstructor
@Slf4j
public class OrderService {

    private final OrderRepository orderRepository;
    private final OutboxEventPublisher outboxPublisher;

    @Transactional
    public Order createOrder(String customerId, BigDecimal amount, String currency) {
        Order order = new Order(customerId, amount, currency);
        orderRepository.save(order);

        outboxPublisher.publish(
                EventTypes.AGGREGATE_ORDER,
                order.getId().toString(),
                EventTypes.ORDER_CREATED,
                new OrderCreatedPayload(
                        order.getId(),
                        order.getCustomerId(),
                        order.getAmount(),
                        order.getCurrency(),
                        order.getCreatedAt()
                )
        );

        log.info("Order created: id={}, customer={}, amount={} {}",
                order.getId(), customerId, amount, currency);
        return order;
    }

    @Transactional
    public Order cancelOrder(UUID orderId, String reason) {
        Order order = orderRepository.findById(orderId)
                .orElseThrow(() -> new EntityNotFoundException("Order not found: " + orderId));

        order.cancel();

        outboxPublisher.publish(
                EventTypes.AGGREGATE_ORDER,
                order.getId().toString(),
                EventTypes.ORDER_CANCELLED,
                new OrderCancelledPayload(order.getId(), reason, Instant.now())
        );

        log.info("Order cancelled: id={}, reason={}", order.getId(), reason);
        return order;
    }

    @Transactional(readOnly = true)
    public Order getOrder(UUID orderId) {
        return orderRepository.findById(orderId)
                .orElseThrow(() -> new EntityNotFoundException("Order not found: " + orderId));
    }
}
