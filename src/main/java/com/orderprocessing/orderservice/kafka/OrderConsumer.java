package com.orderprocessing.orderservice.kafka;

import com.orderprocessing.orderservice.event.OrderCreatedEvent;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;
import java.util.List;
import com.orderprocessing.orderservice.service.OrderProcessingService;
import lombok.RequiredArgsConstructor;


@Slf4j
@Service
@RequiredArgsConstructor
public class OrderConsumer {

    private final OrderProcessingService orderProcessingService;

    @KafkaListener(
            topics = "orders",
            groupId = "order-service-group"
    )
    public void consumeOrderCreatedEvents(
            List<OrderCreatedEvent> events) {

        log.info("Received batch size: {}", events.size());

        orderProcessingService.processBatch(events);

        log.info("Batch processed successfully");
    }


}