package com.orderprocessing.orderservice.event;


import lombok.AllArgsConstructor;
import lombok.Data;

import java.time.LocalDateTime;

@AllArgsConstructor
@Data
public class OrderCreatedEvent {
    private Long orderId;
    private String customerId;
    private String productName;
    private Integer quantity;
    private String status;
    private LocalDateTime createdAt;
}
