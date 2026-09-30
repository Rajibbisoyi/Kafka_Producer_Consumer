package com.example.demo.service;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Collections;
import java.util.Properties;

import org.apache.kafka.common.header.Header;

import java.nio.charset.StandardCharsets;

@Service
public class DltRecordReader {

        private final String bootstrapServers;

        // Constructor injection to fetch the Kafka bootstrap servers URL from
        // application.properties
        public DltRecordReader(
                        @Value("${spring.kafka.bootstrap-servers}") String bootstrapServers) {

                this.bootstrapServers = bootstrapServers;
        }

        // Programmatically reads a specific message from Kafka given a topic,
        // partition, and offset
        public ConsumerRecord<String, String> readRecord(
                        String topic,
                        int partition,
                        long offset) {
                // Create properties for the standalone Kafka consumer
                Properties properties = new Properties();
                // Configure the Kafka broker connection endpoint
                properties.put(
                                "bootstrap.servers",
                                bootstrapServers);
                // Configure key deserializer to handle string keys
                properties.put(
                                "key.deserializer",
                                "org.apache.kafka.common.serialization.StringDeserializer");
                // Configure value deserializer to handle string message bodies
                properties.put(
                                "value.deserializer",
                                "org.apache.kafka.common.serialization.StringDeserializer");
                // Generate a random unique group ID using nanoTime to prevent consumer group
                // rebalance conflicts
                properties.put(
                                "group.id",
                                "dlt-replay-reader-" + System.nanoTime());
                // Set auto offset reset to "none" because we will explicitly seek to a specific
                // offset manually
                properties.put(
                                "auto.offset.reset",
                                "none");
                // Disable automatic offset commits
                properties.put(
                                "enable.auto.commit",
                                "false");

                try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(properties)) {
                        // Define the exact Topic and Partition combination we want to target
                        TopicPartition topicPartition = new TopicPartition(topic, partition);
                        // Manually assign this consumer to the specific partition instead of using
                        // group subscription
                        consumer.assign(
                                        Collections.singletonList(topicPartition));
                        // Force the consumer pointer to seek to the exact offset requested
                        consumer.seek(topicPartition, offset);
                        // Continuously poll the partition until the target record is retrieved
                        while (true) {
                                // Poll Kafka for records with a 2-second timeout window
                                var records = consumer.poll(
                                                Duration.ofSeconds(2));
                                // Iterate through the fetched batch of records
                                for (ConsumerRecord<String, String> record : records) {
                                        // Verify if the current record's offset matches our target offset
                                        if (record.offset() == offset) {
                                                return record;
                                        }
                                }
                        }
                }
        }

        // Utility method to check how many times a failed message has been
        // retried/replayed using headers
        public int getReplayCount(
                        ConsumerRecord<String, String> record) {
                // Retrieve the custom "x-replay-count" header from the message metadata
                Header header = record.headers().lastHeader("x-replay-count");

                if (header == null) {
                        return 0;
                }
                // Convert the header's byte array value into a UTF-8 String and parse it as an
                // integer
                return Integer.parseInt(
                                new String(
                                                header.value(),
                                                StandardCharsets.UTF_8));
        }

        public String getOriginalTopic(
                        ConsumerRecord<String, String> record) {

                Header header = record.headers()
                                .lastHeader("kafka_dlt-original-topic");

                if (header == null) {
                        throw new IllegalStateException(
                                        "Missing original topic header");
                }

                return new String(
                                header.value(),
                                StandardCharsets.UTF_8);
        }
}