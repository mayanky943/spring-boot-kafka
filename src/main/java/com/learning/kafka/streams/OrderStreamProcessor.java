package com.learning.kafka.streams;

import com.learning.kafka.model.OrderEvent;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.Grouped;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.KTable;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Produced;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.support.serializer.JsonSerde;

import java.math.BigDecimal;

/**
 * Kafka Streams topology.
 *
 * <p>Reads order events from {@code streams-input-topic}, re-keys them by customer, then
 * aggregates the running total spend per customer into a {@link KTable}. The KTable is published
 * to {@code streams-output-topic} so other services or queries can consume it.
 *
 * <p>Key concepts:
 * <ul>
 *   <li>{@link KStream} — unbounded record stream (append-only event log).</li>
 *   <li>{@link KTable} — changelog-backed view of latest-value-per-key (essentially a map).</li>
 *   <li>{@code groupByKey().aggregate(...)} — stateful operation persisted in a local RocksDB
 *       state store, automatically backed by an internal changelog topic for fault tolerance.</li>
 *   <li>{@code Materialized} — names and configures that state store.</li>
 * </ul>
 *
 * <p>Spring Boot auto-creates the {@code StreamsBuilderFactoryBean} (because {@code @EnableKafkaStreams}
 * is on the main app). A {@code @Bean} method with a {@link StreamsBuilder} parameter is enough
 * to register a topology — the framework injects the builder and starts the streams app.
 */
@Configuration
@Slf4j
public class OrderStreamProcessor {

    @Value("${app.kafka.topics.streams-input}")
    private String inputTopic;

    @Value("${app.kafka.topics.streams-output}")
    private String outputTopic;

    @Autowired
    public void buildPipeline(StreamsBuilder builder) {
        JsonSerde<OrderEvent> orderSerde = new JsonSerde<>(OrderEvent.class);
        orderSerde.deserializer().addTrustedPackages("com.learning.kafka.model");

        KStream<String, OrderEvent> orders = builder.stream(
                inputTopic, Consumed.with(Serdes.String(), orderSerde));

        KTable<String, BigDecimal> spendPerCustomer = orders
                // re-key the stream by customer so the aggregation is per customer
                .map((k, v) -> KeyValue.pair(v.getCustomerId(), v))
                .peek((k, v) -> log.debug("[streams] keyed {} -> order {}", k, v.getOrderId()))
                .groupByKey(Grouped.with(Serdes.String(), orderSerde))
                .aggregate(
                        () -> BigDecimal.ZERO,
                        (customer, order, total) -> total.add(order.getAmount()),
                        Materialized.<String, BigDecimal>as(
                                org.apache.kafka.streams.state.Stores.persistentKeyValueStore("spend-per-customer-store"))
                                .withKeySerde(Serdes.String())
                                .withValueSerde(new JsonSerde<>(BigDecimal.class)));

        spendPerCustomer.toStream()
                .peek((customer, total) -> log.info("[streams] {} total spend = {}", customer, total))
                .to(outputTopic, Produced.with(Serdes.String(), new JsonSerde<>(BigDecimal.class)));
    }
}
