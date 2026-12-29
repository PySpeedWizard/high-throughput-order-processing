
package com.orderprocessing.orderservice.service;

import com.orderprocessing.orderservice.event.OrderCreatedEvent;
import com.orderprocessing.orderservice.repository.OrderProcessingRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.LocalDateTime;
import java.util.List;

@Service
@RequiredArgsConstructor
public class OrderProcessingService {

    private final OrderProcessingRepository orderProcessingRepository;

    @Transactional
    public void processBatch(List<OrderCreatedEvent> events) {

        for (OrderCreatedEvent event : events) {

            orderProcessingRepository.upsertOrderProcessing(
                    event.getOrderId(),
                    event.getCustomerId(),
                    event.getProductName(),
                    event.getQuantity(),
                    event.getStatus(),
                    LocalDateTime.now()
            );


        }
    }
}
