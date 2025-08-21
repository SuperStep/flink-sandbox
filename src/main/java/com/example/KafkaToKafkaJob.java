
package com.example;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

/**
 * Flink задача для перенаправления сообщений из одного Kafka топика в другой
 * Читает сообщения из flink-input-topic-1 и отправляет в flink-input-topic-2
 */
public class KafkaToKafkaJob {

    public static void main(String[] args) throws Exception {
        // Создание среды выполнения Flink
        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        // Настройка Kafka источника для чтения из flink-input-topic-1
        KafkaSource<String> source = KafkaSource.<String>builder()
                .setBootstrapServers("kafka-broker-1:29092,kafka-broker-2:29093")
                .setTopics("flink-input-topic-1")
                .setGroupId("flink-kafka-consumer-group")
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .build();

        // Создание потока данных из Kafka источника
        DataStream<String> stream = env.fromSource(source, WatermarkStrategy.noWatermarks(), "Kafka Source");

        // Настройка Kafka приемника для записи в flink-input-topic-2
        KafkaSink<String> sink = KafkaSink.<String>builder()
                .setBootstrapServers("kafka-broker-1:29092,kafka-broker-2:29093")
                .setRecordSerializer(KafkaRecordSerializationSchema.builder()
                        .setTopic("flink-input-topic-2")
                        .setValueSerializationSchema(new SimpleStringSchema())
                        .build()
                )
                .build();

        // Подключение потока к приемнику
        stream.sinkTo(sink);

        // Запуск задачи
        env.execute("Kafka to Kafka Transfer Job");
    }
}
