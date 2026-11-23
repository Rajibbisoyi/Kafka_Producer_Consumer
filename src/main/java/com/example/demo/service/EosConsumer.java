package com.example.demo.service;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

@Service
public class EosConsumer {

    private final KafkaTemplate<String, String> kafkaTemplate;

    public EosConsumer(
            KafkaTemplate<String, String> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    @KafkaListener(
            topics = "eos-input",
            groupId = "eos-demo",
            containerFactory = "eosKafkaListenerContainerFactory"
    )
    public void consume(String message) {

        System.out.println(
                "Received: " + message
        );

        String output =
                "Processed-" + message;

        kafkaTemplate.send(
                "eos-output",
                output
        );
        
        System.out.println("Produced: " + output);
        // throw new RuntimeException("Intentional EOS failure");
    }
}