package com.myapp.kafka.topology;

import com.myapp.kafka.domain.Order;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.*;
import org.apache.kafka.streams.state.KeyValueStore;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafkaStreams;
import org.springframework.kafka.support.serializer.JacksonJsonSerde;

@Configuration
@EnableKafkaStreams
public class OrdersKTableTopology {

    public static final String STORE_NAME =
            "orders-current-state-store";

    @Value("${app.kafka.topic.orders}")
    private String ordersTopic;

    @Value("${app.kafka.topic.latest-orders}")
    private String latestOrdersTopic;

    @Bean
    KTable<Integer, Order> ordersTable(
            StreamsBuilder streamsBuilder) {

        Serde<Integer> integerSerde = Serdes.Integer();

        JacksonJsonSerde<Order> orderSerde =
                new JacksonJsonSerde<>(Order.class)
                        .ignoreTypeHeaders()
                        .noTypeInfo();

        // Create KTable with named persistent RocksDB store

        KTable<Integer, Order> ordersTable =
                streamsBuilder.table(
                        ordersTopic,
                        Consumed.with(integerSerde, orderSerde),

                        Materialized
                                .<Integer, Order,
                                        KeyValueStore<Bytes, byte[]>>
                                        as(STORE_NAME)
                                .withKeySerde(integerSerde)
                                .withValueSerde(orderSerde)
                );

        // Convert KTable changes into events

        KStream<Integer, Order> tableChanges =
                ordersTable.toStream();

        // Print table changes

        tableChanges.print(
                Printed.<Integer, Order>toSysOut()
                        .withLabel("KTABLE")
        );

        // Publish table changes

        tableChanges.to(
                latestOrdersTopic,
                Produced.with(integerSerde, orderSerde)
        );

        return ordersTable;
    }
}