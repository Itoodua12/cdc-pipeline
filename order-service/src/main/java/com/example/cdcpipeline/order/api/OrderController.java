package com.example.cdcpipeline.order.api;

import com.example.cdcpipeline.order.domain.Order;
import com.example.cdcpipeline.order.service.OrderService;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.net.URI;
import java.util.UUID;

@RestController
@RequestMapping("/api/v1/orders")
@RequiredArgsConstructor
public class OrderController {

    private final OrderService orderService;

    @PostMapping
    public ResponseEntity<OrderDtos.OrderResponse> create(
            @Valid @RequestBody OrderDtos.CreateOrderRequest request
    ) {
        Order order = orderService.createOrder(request.customerId(), request.amount(), request.currency());
        OrderDtos.OrderResponse body = OrderDtos.OrderResponse.from(order);
        return ResponseEntity
                .created(URI.create("/api/v1/orders/" + order.getId()))
                .body(body);
    }

    @PostMapping("/{id}/cancel")
    public ResponseEntity<OrderDtos.OrderResponse> cancel(
            @PathVariable UUID id,
            @Valid @RequestBody OrderDtos.CancelOrderRequest request
    ) {
        Order order = orderService.cancelOrder(id, request.reason());
        return ResponseEntity.ok(OrderDtos.OrderResponse.from(order));
    }

    @GetMapping("/{id}")
    public ResponseEntity<OrderDtos.OrderResponse> get(@PathVariable UUID id) {
        return ResponseEntity.ok(OrderDtos.OrderResponse.from(orderService.getOrder(id)));
    }
}
