package com.orderprocessing.orderservice.controller;

import com.orderprocessing.orderservice.dto.OrderResponse;
import com.orderprocessing.orderservice.entity.Order;
import com.orderprocessing.orderservice.service.OrderService;
import jakarta.validation.Valid;
import lombok.AllArgsConstructor;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;


@AllArgsConstructor
@RestController
@RequestMapping("/api/orders")
public class OrderController {
    private final OrderService  orderService;

    @PostMapping
    public ResponseEntity<OrderResponse> createOrder(@Valid @RequestBody Order order ){
        Order savedOrder = orderService.createOrder(order);

        OrderResponse orderResponse =  new OrderResponse(
                savedOrder.getId(),
                savedOrder.getCustomerId(),
                savedOrder.getProductName(),
                savedOrder.getQuantity(),
                savedOrder.getStatus(),
                savedOrder.getCreatedAt()
        );
        return ResponseEntity.status(HttpStatus.CREATED).body(orderResponse);
    }

}
