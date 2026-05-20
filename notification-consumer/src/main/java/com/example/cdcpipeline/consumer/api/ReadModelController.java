package com.example.cdcpipeline.consumer.api;

import com.example.cdcpipeline.consumer.readmodel.OrderReadModel;
import com.example.cdcpipeline.consumer.readmodel.OrderReadModelRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;
import java.util.UUID;

@RestController
@RequestMapping("/api/v1/read/orders")
@RequiredArgsConstructor
public class ReadModelController {

    private final OrderReadModelRepository repository;

    @GetMapping
    public List<OrderReadModel> all() {
        return repository.findAll();
    }

    @GetMapping("/{id}")
    public ResponseEntity<OrderReadModel> byId(@PathVariable UUID id) {
        return repository.findById(id)
                .map(ResponseEntity::ok)
                .orElse(ResponseEntity.notFound().build());
    }
}
