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

    @Value("${app.kafka.topic.orders}")
    private String ordersTopic;

    @Value("${app.kafka.topic.latest-orders}")
    private String latestOrdersTopic;


    @Bean
    KTable<Integer, Order>  ordersTable(StreamsBuilder streamsBuilder){
        Serde<Integer> integerSerde = Serdes.Integer();
        JacksonJsonSerde<Order> orderSerde =
                new JacksonJsonSerde<>(Order.class)
                        .ignoreTypeHeaders()
                        .noTypeInfo();
        KTable<Integer,Order> ordersTable=
                streamsBuilder.table(ordersTopic,
                        Consumed.with(integerSerde, orderSerde));

        // RocksDB
        // Peristent State Store
        Materialized.<Integer,Order, KeyValueStore<Bytes,byte[]>>
                as("orders-current-state-store")
                .withKeySerde(integerSerde)
                .withValueSerde(orderSerde);
        // Data in the table convert all the changes as events
        ordersTable.toStream()
                .peek((key,order) ->    {
                   if(order == null){
                       System.out.printf(
                               "KTABLE DELETE: OrderId=%s%n",
                               key
                       );
                   }else {

                       System.out.printf(
                               "KTABLE UPSERT: OrderId=%s Amount=%s%n",
                               key,
                               order.finalAmount()
                       );
                   }
                }).to(latestOrdersTopic, Produced.with(integerSerde, orderSerde));
     return ordersTable;
    }

}
