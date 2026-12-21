package com.example;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.FilterFunction;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

public class KafkaFilterJob {

    public static void main(String[] args) throws Exception {
        // 1. Set up the execution environment
        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        // 2. Configure the Kafka Source
        KafkaSource<String> source = KafkaSource.<String>builder()
                .setBootstrapServers("my-cluster-kafka-bootstrap.kafka.svc.cluster.local:9092")
                .setTopics("my-topic")
                .setGroupId("flink-consumer-group")
                .setStartingOffsets(OffsetsInitializer.latest())
                .setValueOnlyDeserializer(new SimpleStringSchema())
                // Optional: Add SASL/SCRAM or TLS properties if authentication is enabled
                // .setProperty("security.protocol", "SASL_PLAINTEXT")
                // .setProperty("sasl.mechanism", "SCRAM-SHA-512")
                // .setProperty("sasl.jaas.config", "org.apache.kafka.common.security.scram.ScramLoginModule required username=\"my-user\" password=\"my-password\";")
                .build();

        // 3. Create the DataStream from the Kafka source
        DataStream<String> rawStream = env.fromSource(
                source,
                WatermarkStrategy.noWatermarks(),
                "Kafka Source"
        );

        // 4. Filter out unwanted events (return true to KEEP, false to IGNORE)
        DataStream<String> filteredStream = rawStream.filter(new FilterFunction<String>() {
            @Override
            public boolean filter(String event) throws Exception {
                if (event == null || event.trim().isEmpty()) {
                    return false; // Ignore empty messages
                }
                // Example: Ignore heartbeat or healthcheck events
                if (event.contains("Hey World!")) {
                    return false;
                }
                return true; // Keep everything else
            }
        });

        // 5. Sink or further process the valid events
        filteredStream.print(); // Replace with your downstream sink (Kafka, Postgres, S3, etc.)

        // 6. Execute the Flink job
        env.execute("Kafka Consume and Filter Job");
    }
}
