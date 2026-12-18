package com.myapp.kafka.topology;

import com.myapp.kafka.domain.Order;
import com.myapp.kafka.domain.OrderType;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.kstream.*;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafkaStreams;
import org.springframework.kafka.support.serializer.JacksonJsonSerde;

@Configuration
@EnableKafkaStreams
public class OrdersStreamTopology {

    @Value("${app.kafka.topic.orders}")
    private String ordersTopic;

    @Value("${app.kafka.topic.general-orders}")
    private String generalOrdersTopic;

    @Value("${app.kafka.topic.restaurant-orders}")
    private String restaurantOrdersTopic;

    @Bean
    Topology statelessTopology(StreamsBuilder builder) {

        Predicate<Integer, Order> generalOrderPredicate =
                (key,order) -> order.orderType()== OrderType.GENERAL;

        Predicate<Integer, Order> restaurantOrderPredicate =
                (key,order) -> order.orderType()== OrderType.RESTAURANT;

        Serde<Integer> integerSerde = Serdes.Integer();
        JacksonJsonSerde<Order> orderSerde =
                new JacksonJsonSerde<>(Order.class)
                        .ignoreTypeHeaders()
                        .noTypeInfo();
        // DAG Source Processor
        KStream<Integer,Order> ordersStream=
        builder.stream(ordersTopic, Consumed.with(integerSerde, orderSerde));

        // DAG Stream Processor
        ordersStream.split(Named.as("order-type-"))
                .branch(generalOrderPredicate,
                        Branched.withConsumer(generalOrders ->{
                            generalOrders.print(
                                    Printed.<Integer, Order>toSysOut()
                                            .withLabel("general-orders")
                            );
                            generalOrders.to(generalOrdersTopic,
                                    Produced.with(Serdes.Integer(), orderSerde));

                        })).branch(restaurantOrderPredicate,
                        Branched.withConsumer(restaurantOrders ->{
                            restaurantOrders.print(
                                    Printed.<Integer, Order>toSysOut()
                                            .withLabel("restaurant-orders")
                            );
                            restaurantOrders.to(restaurantOrdersTopic,
                                    Produced.with(Serdes.Integer(), orderSerde));

                        }))
        ;

        return builder.build();

    }
}
