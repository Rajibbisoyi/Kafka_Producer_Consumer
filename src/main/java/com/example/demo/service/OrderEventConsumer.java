// package com.example.demo.service;

// import com.example.demo.entity.ProcessedEvent;
// import com.example.demo.repository.ProcessedEventRepository;

// import org.springframework.kafka.annotation.KafkaListener;
// import org.springframework.stereotype.Service;
// import org.springframework.transaction.annotation.Transactional;

// @Service
// public class OrderEventConsumer {

//     private final ProcessedEventRepository processedEventRepository;

//     public OrderEventConsumer(
//             ProcessedEventRepository processedEventRepository
//     ) {
//         this.processedEventRepository = processedEventRepository;
//     }

//     @KafkaListener(
//             topics = "order-events-v2",
//             groupId = "order-service"
//     )
//     @Transactional
//     public void consume(String message) {

//         System.out.println("Received Kafka event:");
//         System.out.println(message);

//         // TODO:
//         // Extract eventId from message

//         // TODO:
//         // Check processed_events

//         // TODO:
//         // Process the order

//         // TODO:
//         // Save eventId to processed_events
//     }
// }

package com.example.demo.service;

import com.example.demo.dto.OrderCreatedEvent;
import com.example.demo.entity.ProcessedEvent;
import com.example.demo.repository.ProcessedEventRepository;
import com.fasterxml.jackson.databind.ObjectMapper;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class OrderEventConsumer {

        private final ProcessedEventRepository processedEventRepository;
        private final ObjectMapper objectMapper;

        public OrderEventConsumer(
                        ProcessedEventRepository processedEventRepository,
                        ObjectMapper objectMapper) {
                this.processedEventRepository = processedEventRepository;
                this.objectMapper = objectMapper;
        }

        @KafkaListener(topics = "order-events-v2", groupId = "order-service")
        @Transactional
        public void consume(String message, Acknowledgment acknowledgment) {

                try {

                        // 1. Convert JSON → Java object
                        OrderCreatedEvent event = objectMapper.readValue(
                                        message,
                                        OrderCreatedEvent.class);

                        String eventId = event.getEventId();

                        System.out.println(
                                        "Received event: " + eventId);
                        // TEMPORARY EXPERIMENT
                        if (eventId.equals("DLT-TEST-005")) {
                                throw new RuntimeException(
                                                "🔥 INTENTIONAL REPLAY FAILURE");
                        }

                        // 2. Check whether we already processed this event
                        int claimed = processedEventRepository.tryClaimEvent(eventId);

                        if (claimed == 0) {

                                System.out.println(
                                                "Duplicate event. Ignoring: " + eventId);

                                acknowledgment.acknowledge();
                                return;
                        }

                        // // 3. Process the business event
                        // System.out.println(
                        // "Processing order: "
                        // + event.getOrderId());

                        // // For now our business processing is just logging.
                        // // Later this could update another DB table,
                        // // call another service, etc.

                        // // // 4. Record that this event was processed
                        // // ProcessedEvent processedEvent =
                        // // new ProcessedEvent(eventId);

                        // // processedEventRepository.save(processedEvent);
                        // // 4. Save event ID
                        // processedEventRepository.saveAndFlush(
                        // new ProcessedEvent(eventId));

                        System.out.println(
                                        "Event marked as processed: "
                                                        + eventId);

                        // System.out.println(
                        // "💥 CRASH AFTER DB SUCCESS, BEFORE KAFKA ACK");

                        // System.exit(1);

                        // // This line will NEVER execute

                        throw new RuntimeException(
                                        "Simulated business failure");
                        // System.out.println(
                        // "I claimed the event: " + eventId);

                        // // Business processing here

                        // acknowledgment.acknowledge();

                } catch (Exception e) {

                        throw new RuntimeException(
                                        "Failed to process Kafka event",
                                        e);
                }
        }
}