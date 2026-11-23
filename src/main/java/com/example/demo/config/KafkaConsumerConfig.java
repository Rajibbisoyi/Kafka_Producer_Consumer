// package com.example.demo.config;

// import org.springframework.context.annotation.Bean;
// import org.springframework.context.annotation.Configuration;

// import org.springframework.kafka.listener.DefaultErrorHandler;
// import org.springframework.util.backoff.FixedBackOff;

// @Configuration
// public class KafkaConsumerConfig {

//     @Bean
//     public DefaultErrorHandler errorHandler() {
//         //3 retry and retry duration is 1 sec
//         FixedBackOff backOff =
//                 new FixedBackOff(1000L, 3L);

//         return new DefaultErrorHandler(backOff);
//     }
// }

// package com.example.demo.config;

// import org.springframework.context.annotation.Bean;
// import org.springframework.context.annotation.Configuration;

// import org.springframework.kafka.core.KafkaTemplate;
// import org.springframework.kafka.listener.DefaultErrorHandler;
// import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;

// import org.springframework.util.backoff.FixedBackOff;

// @Configuration
// public class KafkaConsumerConfig {

//     @Bean
//     public DefaultErrorHandler errorHandler(
//             KafkaTemplate<String, String> kafkaTemplate) {

//         DeadLetterPublishingRecoverer recoverer =
//                 new DeadLetterPublishingRecoverer(kafkaTemplate);

//         FixedBackOff backOff =
//                 new FixedBackOff(1000L, 3L);

//         return new DefaultErrorHandler(
//                 recoverer,
//                 backOff
//         );
//     }
// }

// package com.example.demo.config;

// import org.apache.kafka.common.TopicPartition;
// import org.springframework.context.annotation.Bean;
// import org.springframework.context.annotation.Configuration;
// import org.springframework.kafka.core.KafkaTemplate;
// import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
// import org.springframework.kafka.listener.DefaultErrorHandler;
// import org.springframework.util.backoff.FixedBackOff;
// import org.apache.kafka.common.TopicPartition;
// @Configuration
// public class KafkaConsumerConfig {

//    @Bean
// public DefaultErrorHandler errorHandler(
//         KafkaTemplate<String, String> kafkaTemplate) {

//     DeadLetterPublishingRecoverer recoverer =
//             new DeadLetterPublishingRecoverer(
//                     kafkaTemplate,
//                     (record, exception) -> {

//                         System.out.println("🔥 RECOVERING TO DLT");
//                         System.out.println("Original topic: " + record.topic());
//                         System.out.println("Original partition: " + record.partition());
//                         System.out.println("Original offset: " + record.offset());
//                         System.out.println("Exception: " + exception.getMessage());

//                         return new TopicPartition(
//                                 record.topic() + ".DLT",
//                                 record.partition()
//                         );
//                     });

//     recoverer.setFailIfSendResultIsError(true);

//     FixedBackOff backOff = new FixedBackOff(1000L, 3L);

//     return new DefaultErrorHandler(recoverer, backOff);
// }
// }






// When building a fully transactional pipeline (like your KafkaTransactionManager setup), you want message consumption, processing, and production to be tightly bound.

//////////////////////////////////////////////////////////////////////transactional kafka consumer congif config //////////////////////////////////////////////////////
// package com.example.demo.config;

// import org.springframework.context.annotation.Bean;
// import org.springframework.context.annotation.Configuration;
// import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
// import org.springframework.kafka.core.ConsumerFactory;
// import org.springframework.kafka.core.KafkaTemplate;
// import org.springframework.kafka.transaction.KafkaTransactionManager;

// @Configuration
// public class KafkaConsumerConfig {

//     @Bean
//     public ConcurrentKafkaListenerContainerFactory<String, String>
//     eoskafkaListenerContainerFactory(
//             ConsumerFactory<String, String> consumerFactory,
//             KafkaTransactionManager<String, String> transactionManager) {

//         ConcurrentKafkaListenerContainerFactory<String, String> factory =
//                 new ConcurrentKafkaListenerContainerFactory<>();

//         factory.setConsumerFactory(consumerFactory);

//         factory.getContainerProperties()
//                 .setKafkaAwareTransactionManager(transactionManager);

//         return factory;
//     }
// }


package com.example.demo.config;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.transaction.KafkaTransactionManager;

@Configuration
public class KafkaConsumerConfig {

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, String>
            eosKafkaListenerContainerFactory(
                    ConsumerFactory<String, String> consumerFactory,
                    KafkaTransactionManager<String, String> transactionManager) {

        ConcurrentKafkaListenerContainerFactory<String, String> factory =
                new ConcurrentKafkaListenerContainerFactory<>();

        factory.setConsumerFactory(consumerFactory);

        factory.getContainerProperties()
                .setKafkaAwareTransactionManager(transactionManager);

        return factory;
    }
}
