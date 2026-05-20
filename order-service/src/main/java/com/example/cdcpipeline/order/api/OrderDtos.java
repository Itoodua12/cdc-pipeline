package com.example.cdcpipeline.order.api;

import com.example.cdcpipeline.order.domain.Order;
import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

public final class OrderDtos {

    private OrderDtos() {}

    public record CreateOrderRequest(
            @NotBlank String customerId,
            @NotNull @DecimalMin(value = "0.01") BigDecimal amount,
            @NotBlank @Size(min = 3, max = 3) String currency
    ) {}

    public record CancelOrderRequest(
            @NotBlank String reason
    ) {}

    public record OrderResponse(
            UUID id,
            String customerId,
            BigDecimal amount,
            String currency,
            String status,
            Instant createdAt,
            Instant updatedAt
    ) {
        public static OrderResponse from(Order order) {
            return new OrderResponse(
                    order.getId(),
                    order.getCustomerId(),
                    order.getAmount(),
                    order.getCurrency(),
                    order.getStatus().name(),
                    order.getCreatedAt(),
                    order.getUpdatedAt()
            );
        }
    }
}
