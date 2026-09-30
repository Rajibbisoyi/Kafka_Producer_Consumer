// package com.example.demo.service;

// import org.springframework.kafka.core.KafkaTemplate;
// import org.springframework.stereotype.Service;

// @Service
// public class DltReplayService {

//     private final KafkaTemplate<String, String> kafkaTemplate;

//     public DltReplayService(
//             KafkaTemplate<String, String> kafkaTemplate) {

//         this.kafkaTemplate = kafkaTemplate;
//     }

//     public void replay(
//             String key,
//             String payload,
//             String originalTopic) throws Exception {

//         System.out.println("🔥 REPLAYING DLT MESSAGE");

//         System.out.println("Target topic: " + originalTopic);
//         System.out.println("Payload: " + payload);

//         var result = kafkaTemplate
//                 .send(originalTopic, key, payload)
//                 .get();

//         System.out.println("✅ Replay successful");

//         System.out.println("New topic: "
//                 + result.getRecordMetadata().topic());

//         System.out.println("New partition: "
//                 + result.getRecordMetadata().partition());

//         System.out.println("New offset: "
//                 + result.getRecordMetadata().offset());
//     }

//     // this is async which is dangerous
//     // public void replay(
//     // String key,
//     // String payload,
//     // String originalTopic) {

//     // System.out.println();
//     // System.out.println("🔥 REPLAYING DLT MESSAGE");

//     // System.out.println("Target topic: " + originalTopic);
//     // System.out.println("Payload: " + payload);

//     // kafkaTemplate
//     // .send(originalTopic, key, payload)
//     // .whenComplete((result, exception) -> {

//     // if (exception != null) {

//     // System.out.println(
//     // "❌ Replay failed: " +
//     // exception.getMessage());

//     // return;
//     // }

//     // System.out.println(
//     // "✅ Replay successful");

//     // System.out.println(
//     // "New topic: " +
//     // result.getRecordMetadata().topic());

//     // System.out.println(
//     // "New partition: " +
//     // result.getRecordMetadata().partition());

//     // System.out.println(
//     // "New offset: " +
//     // result.getRecordMetadata().offset());
//     // });
//     // }
// }

//------------------------------------------ Adding the x-replay-count for Replay Loop Protection ----------------------------------------------------

package com.example.demo.service;

import java.nio.charset.StandardCharsets;

import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.internals.RecordHeader;

import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

@Service
public class DltReplayService {

        private static final int MAX_REPLAY_COUNT = 3;

        private final KafkaTemplate<String, String> kafkaTemplate;

        public DltReplayService(
                        KafkaTemplate<String, String> kafkaTemplate) {

                this.kafkaTemplate = kafkaTemplate;
        }

        public void replay(
                        String key,
                        String payload,
                        String originalTopic,
                        int currentReplayCount) throws Exception {

                if (currentReplayCount >= MAX_REPLAY_COUNT) {

                        System.out.println(
                                        "❌ Replay refused. Maximum replay count reached: "
                                                        + currentReplayCount);

                        return;
                }

                int newReplayCount = currentReplayCount + 1;

                System.out.println("🔥 REPLAYING DLT MESSAGE");
                System.out.println("Target topic: " + originalTopic);
                System.out.println("Replay count: " + newReplayCount);

                ProducerRecord<String, String> record = new ProducerRecord<>(
                                originalTopic,
                                key,
                                payload);

                record.headers().add(
                                new RecordHeader(
                                                "x-replay-count",
                                                String.valueOf(newReplayCount)
                                                                .getBytes(StandardCharsets.UTF_8)));

                var result = kafkaTemplate
                                .send(record)
                                .get();

                System.out.println("✅ Replay successful");
                System.out.println(
                                "New topic: "
                                                + result.getRecordMetadata().topic());

                System.out.println(
                                "New partition: "
                                                + result.getRecordMetadata().partition());

                System.out.println(
                                "New offset: "
                                                + result.getRecordMetadata().offset());
        }
}