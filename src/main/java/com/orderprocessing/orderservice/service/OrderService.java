package com.orderprocessing.orderservice.service;

import com.orderprocessing.orderservice.entity.Order;
import com.orderprocessing.orderservice.event.OrderCreatedEvent;
import com.orderprocessing.orderservice.kafka.OrderProducer;
import com.orderprocessing.orderservice.repository.OrderRepository;
import lombok.AllArgsConstructor;
import org.springframework.stereotype.Service;

import java.time.LocalDateTime;

@AllArgsConstructor
@Service
public class OrderService {
    private final OrderRepository orderRepository;
    private final OrderProducer orderProducer;



    public Order createOrder(Order order){
        order.setStatus("CREATED");
        order.setCreatedAt(LocalDateTime.now());

        Order savedOrder = orderRepository.save(order);

        OrderCreatedEvent event = new OrderCreatedEvent(
                savedOrder.getId(),
                savedOrder.getCustomerId(),
                savedOrder.getProductName(),
                savedOrder.getQuantity(),
                savedOrder.getStatus(),
                savedOrder.getCreatedAt()
        );

        orderProducer.sendOrderCreatedEvent(event);
        return savedOrder;
    }
}
