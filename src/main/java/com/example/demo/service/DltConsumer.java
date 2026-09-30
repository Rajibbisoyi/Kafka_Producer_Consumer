package com.example.demo.service;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

@Service
public class DltConsumer {

        @KafkaListener(topics = "order-events-v2.DLT", groupId = "dlt-debugger")
        public void consume(ConsumerRecord<String, String> record) {

                System.out.println();
                System.out.println("========================================");
                System.out.println("        DLT MESSAGE RECEIVED");
                System.out.println("========================================");

                // 1. Payload
                System.out.println("DLT payload:");
                System.out.println(record.value());

                // // headers
                // System.out.println("DLT Headers:");
                // System.out.println(record.headers());

                System.out.println();
                // x-replay-count
                Header replayCountHeader = record.headers().lastHeader("x-replay-count");

                int replayCount = 0;

                if (replayCountHeader != null) {
                        replayCount = Integer.parseInt(
                                        new String(
                                                        replayCountHeader.value(),
                                                        StandardCharsets.UTF_8));
                }

                System.out.println("Replay count: " + replayCount);

                // 2. DLT record's own metadata
                System.out.println("DLT topic: " + record.topic());
                System.out.println("DLT partition: " + record.partition());
                System.out.println("DLT offset: " + record.offset());

                System.out.println();

                // 3. Original topic
                System.out.println(
                                "Original topic: " +
                                                getStringHeader(record, "kafka_dlt-original-topic"));

                // 4. Original partition
                System.out.println(
                                "Original partition: " +
                                                getIntegerHeader(record, "kafka_dlt-original-partition"));

                // 5. Original offset
                System.out.println(
                                "Original offset: " +
                                                getLongHeader(record, "kafka_dlt-original-offset"));

                // 6. Exception
                System.out.println(
                                "Exception: " +
                                                getStringHeader(record, "kafka_dlt-exception-fqcn"));

                // 7. Exception message
                System.out.println(
                                "Exception message: " +
                                                getStringHeader(record, "kafka_dlt-exception-message"));

                // 8. Consumer group
                System.out.println(
                                "Consumer group: " +
                                                getStringHeader(record, "kafka_dlt-original-consumer-group"));

                System.out.println("========================================");
                System.out.println();

        }

        private String getStringHeader(
                        ConsumerRecord<String, String> record,
                        String headerName) {

                Header header = record.headers().lastHeader(headerName);

                if (header == null) {
                        return "NOT FOUND";
                }

                return new String(
                                header.value(),
                                StandardCharsets.UTF_8);
        }

        private int getIntegerHeader(
                        ConsumerRecord<String, String> record,
                        String headerName) {

                Header header = record.headers().lastHeader(headerName);

                if (header == null) {
                        return -1;
                }

                return ByteBuffer
                                .wrap(header.value())
                                .getInt();
        }

        private long getLongHeader(
                        ConsumerRecord<String, String> record,
                        String headerName) {

                Header header = record.headers().lastHeader(headerName);

                if (header == null) {
                        return -1;
                }

                return ByteBuffer
                                .wrap(header.value())
                                .getLong();
        }
}

// package com.example.demo.service;

// import org.apache.kafka.clients.consumer.ConsumerRecord;
// import org.apache.kafka.common.header.Header;
// import org.springframework.kafka.annotation.KafkaListener;
// import org.springframework.stereotype.Service;

// import java.nio.ByteBuffer;
// import java.nio.charset.StandardCharsets;

// @Service
// public class DltConsumer {

// private final DltReplayService dltReplayService;

// public DltConsumer(DltReplayService dltReplayService) {
// this.dltReplayService = dltReplayService;
// }

// @KafkaListener(
// topics = "order-events-v2.DLT",
// groupId = "dlt-debugger"
// )
// public void consume(ConsumerRecord<String, String> record) {

// System.out.println();
// System.out.println("========================================");
// System.out.println(" DLT MESSAGE RECEIVED");
// System.out.println("========================================");

// System.out.println("DLT payload:");
// System.out.println(record.value());

// System.out.println();

// String originalTopic =
// getStringHeader(record, "kafka_dlt-original-topic");

// int originalPartition =
// getIntegerHeader(record, "kafka_dlt-original-partition");

// long originalOffset =
// getLongHeader(record, "kafka_dlt-original-offset");

// String exception =
// getStringHeader(record, "kafka_dlt-exception-fqcn");

// String exceptionMessage =
// getStringHeader(record, "kafka_dlt-exception-message");

// String consumerGroup =
// getStringHeader(record, "kafka_dlt-original-consumer-group");

// System.out.println("Original topic: " + originalTopic);
// System.out.println("Original partition: " + originalPartition);
// System.out.println("Original offset: " + originalOffset);
// System.out.println("Exception: " + exception);
// System.out.println("Exception message: " + exceptionMessage);
// System.out.println("Consumer group: " + consumerGroup);

// System.out.println("========================================");

// // // REPLAY this will create infinite loop
// // dltReplayService.replay(
// // record.key(),
// // record.value(),
// // originalTopic
// // );

// if (record.value().contains("DLT-TEST-004")) {

// dltReplayService.replay(
// record.key(),
// record.value(),
// originalTopic);

// } else {

// System.out.println(
// "Skipping automatic replay");
// }
// }

// private String getStringHeader(
// ConsumerRecord<String, String> record,
// String headerName) {

// Header header = record.headers().lastHeader(headerName);

// if (header == null) {
// return "NOT FOUND";
// }

// return new String(
// header.value(),
// StandardCharsets.UTF_8
// );
// }

// private int getIntegerHeader(
// ConsumerRecord<String, String> record,
// String headerName) {

// Header header = record.headers().lastHeader(headerName);

// if (header == null) {
// return -1;
// }

// return ByteBuffer
// .wrap(header.value())
// .getInt();
// }

// private long getLongHeader(
// ConsumerRecord<String, String> record,
// String headerName) {

// Header header = record.headers().lastHeader(headerName);

// if (header == null) {
// return -1;
// }

// return ByteBuffer
// .wrap(header.value())
// .getLong();
// }
// }