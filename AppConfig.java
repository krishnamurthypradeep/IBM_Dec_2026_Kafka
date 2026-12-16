package com.myapp.kafka.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.config.TopicConfig;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
public class AppConfig {


    //kafka-topics --bootstrap-server localhost:9092 \
    //  --create \
    //  --topic "$topicName" \
    //  --partitions "$partitions" \
    //  --replication-factor "$replicas" \
    //  --config min.insync.replicas=2
    @Bean
    NewTopic orderTopic(){
      return TopicBuilder.name("spring-orders")
              .partitions(3)
              .replicas(3)
              .config(TopicConfig.MIN_IN_SYNC_REPLICAS_CONFIG,"2").build();
    }

}
