package com.orderprocessing.orderservice.kafka;


import com.orderprocessing.orderservice.event.OrderCreatedEvent;
import lombok.AllArgsConstructor;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

@Service
@AllArgsConstructor
public class OrderProducer {

    private final KafkaTemplate<String , OrderCreatedEvent> kafkaTemplate;

    public void sendOrderCreatedEvent(OrderCreatedEvent orderCreatedEvent){

        kafkaTemplate.send("orders",orderCreatedEvent.getOrderId().toString(),orderCreatedEvent);

    }
}
