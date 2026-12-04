package com.myapp.payment.log;

import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.util.Properties;

@Component
public class KafkaLogProducer {

    private static final String TOPIC = "mylogs";

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    @Value("${spring.application.name}")
    private String serviceName;

    private KafkaProducer<String, String> producer;

    @PostConstruct
    public void init() {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        producer = new KafkaProducer<>(props);
    }

    public void info(String message) {
        send("INFO", message);
    }

    public void warn(String message) {
        send("WARN", message);
    }

    public void error(String message) {
        send("ERROR", message);
    }

    private void send(String level, String message) {
        String json = "{\"@timestamp\":" + System.currentTimeMillis()
                + ",\"level\":\"" + level + "\""
                + ",\"service\":\"" + serviceName + "\""
                + ",\"message\":\"" + message.replace("\"", "'") + "\"}";
        producer.send(new ProducerRecord<>(TOPIC, serviceName, json));
    }

    @PreDestroy
    public void close() {
        if (producer != null) {
            producer.close();
        }
    }
}
