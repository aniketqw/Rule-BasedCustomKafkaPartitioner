package com.example.kafka;

import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.serialization.StringSerializer;

import java.util.Properties;

public class KafkaProducerDemo {

    public static void main(String[] args) {

        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());

        // 🔑 Register Custom Partitioner (fully-qualified class name)
        props.put(ProducerConfig.PARTITIONER_CLASS_CONFIG,
            "com.example.kafka.CustomPartitioner");

        Producer<String, String> producer = new KafkaProducer<>(props);

        send(producer, "orders", "INDIA", "Order-1");
        send(producer, "orders", "GERMANY", "Order-2");
        send(producer, "orders", "USA", "Order-3");
        send(producer, "orders", "FRANCE", "Order-4");
        send(producer, "orders", "USA", "Order-5");

        producer.close();
    }

    private static void send(Producer<String, String> producer,
                             String topic, String key, String value) {

        ProducerRecord<String, String> record =
                new ProducerRecord<>(topic, key, value);

        producer.send(record, (metadata, exception) -> {
            if (exception == null) {
                System.out.printf(
                    "Sent key=%s value=%s → partition=%d%n",
                    key, value, metadata.partition()
                );
            } else {
                exception.printStackTrace();
            }
        });
    }
}