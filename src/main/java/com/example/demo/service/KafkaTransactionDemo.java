package com.example.demo.service;

import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

@Service
public class KafkaTransactionDemo {

    private final KafkaTemplate<String, String> kafkaTemplate;

    public KafkaTransactionDemo(
            KafkaTemplate<String, String> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    public void successfulTransaction() {

        kafkaTemplate.executeInTransaction(template -> {

            template.send(
                    "transaction-test",
                    "A");

            template.send(
                    "transaction-test",
                    "B");

            template.send(
                    "transaction-test",
                    "C");

            return true;
        });
    }

    public void failedTransaction() {

        kafkaTemplate.executeInTransaction(template -> {

            template.send(
                    "transaction-test",
                    "X");

            template.send(
                    "transaction-test",
                    "Y");

            throw new RuntimeException(
                    "🔥 INTENTIONAL TRANSACTION FAILURE");
        });
    }
}