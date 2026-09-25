package com.example.demo.service;

import com.example.demo.entity.OutboxEvent;
import com.example.demo.repository.OutboxEventRepository;

import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import java.util.List;
import java.util.concurrent.CompletableFuture;

@Service
public class OutboxPublisher {

        private final OutboxEventRepository outboxEventRepository;
        private final KafkaTemplate<String, String> kafkaTemplate;

        public OutboxPublisher(
                        OutboxEventRepository outboxEventRepository,
                        KafkaTemplate<String, String> kafkaTemplate) {
                this.outboxEventRepository = outboxEventRepository;
                this.kafkaTemplate = kafkaTemplate;
        }

        @Scheduled(fixedDelay = 5000)
        public void publishEvents() {

                List<OutboxEvent> events = outboxEventRepository.findByStatus("NEW");

                for (OutboxEvent event : events) {

                        System.out.println(
                                        "Publishing outbox event: " + event.getId());

                        try {

                                String kafkaMessage = "{"
                                                + "\"eventId\":\"" + event.getEventId() + "\","
                                                + "\"eventType\":\"" + event.getEventType() + "\","
                                                + "\"orderId\":\"" + event.getAggregateId() + "\""
                                                + "}";

                                // send() is asynchronous and Spring Kafka sends the producer request
                                // asynchronously.It returns a: CompletableFuture<SendResult<String, String>>
                                // Then: .get() means: Wait here until the Kafka send succeeds or fails. So your
                                // thread blocks at: .get(); until Kafka responds.
                                kafkaTemplate
                                                .send(
                                                                "order-events-v2",
                                                                event.getAggregateId(),
                                                                kafkaMessage)
                                                .get();

                                System.out.println(
                                                "Kafka publish successful: "
                                                                + event.getAggregateId());
                                // System.out.println("💥 CRASH AFTER KAFKA SUCCESS");

                                // System.exit(1);
                                event.setStatus("PUBLISHED");

                                outboxEventRepository.save(event);

                                System.out.println(
                                                "Outbox event marked PUBLISHED: "
                                                                + event.getId());

                        } catch (Exception e) {

                                System.out.println(
                                                "Kafka publish failed for event: "
                                                                + event.getId());

                                e.printStackTrace();
                        }
                }
        }
}