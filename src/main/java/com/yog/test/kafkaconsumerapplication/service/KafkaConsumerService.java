package com.yog.test.kafkaconsumerapplication.service;

import com.yog.test.kafakaproducer.model.OrderEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

/**
 * KafkaConsumerService listens to Kafka topics.
 * DB writes are handled via Kafka Connect, not here.
 */
@Service
public class KafkaConsumerService {

    private static final Logger log = LoggerFactory.getLogger(KafkaConsumerService.class);

    // Listener for new order events
    @KafkaListener(topics = "new_orders_topic", groupId = "order-consumer-group")
    public void listenNewOrders(OrderEvent event) {
        log.info("Received New Order Event: {}", event);
        // Perform any business logic here (validations, notifications)
        processEvent(event);
    }

    // Listener for processing updates
    @KafkaListener(topics = "processing_updates_topic", groupId = "order-consumer-group")
    public void listenProcessingUpdates(OrderEvent event) {
        log.info("Received Processing Update Event: {}", event);
        processEvent(event);
    }

    // Listener for shipped orders
    @KafkaListener(topics = "shipped_orders_topic", groupId = "order-consumer-group")
    public void listenShippedOrders(OrderEvent event) {
        log.info("Received Shipped Order Event: {}", event);
        processEvent(event);
    }

    // Common business logic for all events
    private void processEvent(OrderEvent event) {
        // Example: trigger downstream services, send notifications, etc.
        log.debug("Processing event for orderId: {}", event.getOrderId());
        // DB write removed → Kafka Connect handles persistence
    }
}
