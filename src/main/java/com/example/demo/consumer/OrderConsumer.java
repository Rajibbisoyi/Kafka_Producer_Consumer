// package com.example.demo.consumer;

// import org.springframework.kafka.annotation.KafkaListener;
// import org.springframework.kafka.support.Acknowledgment;
// import org.springframework.stereotype.Service;

// import com.example.demo.service.PaymentService;

// @Service
// public class OrderConsumer {

//     // @KafkaListener(topics = "orders", groupId = "spring-reliability")
//     @KafkaListener(topics = "reliability-orders", groupId = "reliability-crash-test")
//     public void consume(String message, Acknowledgment ack) {

//         System.out.println("Received: " + message);

//         System.out.println("Processing: " + message);

//         System.out.println("Processed successfully.");

//         System.out.println("💥 Crashing BEFORE ACK");

//         System.exit(1);
//     }
// }

// public class OrderConsumer {

//     // @KafkaListener(topics = "orders", groupId = "spring-reliability")
//     @KafkaListener(topics = "reliability-orders", groupId = "reliability-crash-test")
//     public void consume(String message, Acknowledgment ack) {

//         System.out.println("Received: " + message);

//         System.out.println("Processing: " + message);

//         System.out.println("Processed successfully.");

//         ack.acknowledge();

//         System.out.println("ACKNOWLEDGED");
//     }
// }

// public class OrderConsumer {

//     @KafkaListener(
//             topics = "reliability-orders",
//             groupId = "reliability-db-test"
//     )
//     public void consume(String message, Acknowledgment ack) {

//         System.out.println("Received: " + message);

//         // Simulate database operation
//         System.out.println("Saving " + message + " to database...");

//         System.out.println("DATABASE SAVE SUCCESS");

//         // Simulate application crash AFTER DB operation
//         System.out.println("💥 CRASH BEFORE ACK");
//         System.exit(1);
//     }
// }




package com.example.demo.consumer;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Service;

import com.example.demo.service.PaymentService;

// @Service
public class OrderConsumer {

    private final PaymentService paymentService;

    public OrderConsumer(PaymentService paymentService) {
        this.paymentService = paymentService;
    }

    @KafkaListener(
           topics = "payment-crash-test",  //creating new topic also 
            groupId = "reliability-db-crash-test" // new group
    )
    public void consume(String message, Acknowledgment ack) {
        System.out.println("Received from Kafka: " + message);
        paymentService.processPayment(message);
        // System.out.println("💥 CRASH AFTER DATABASE OPERATION, BEFORE ACK");

        // System.exit(1);
        ack.acknowledge();
        System.out.println("Kafka message acknowledged: " + message);
    }
}