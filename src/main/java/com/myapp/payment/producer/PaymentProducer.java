package com.myapp.payment.producer;

import com.myapp.payment.dto.Payment;
import com.myapp.payment.log.KafkaLogProducer;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Component;

import java.util.concurrent.CompletableFuture;

@Slf4j
@Component
public class PaymentProducer {

    private static final String TOPIC = "payments";
    private final KafkaTemplate<String, Payment> kafkaTemplate;
    private final KafkaLogProducer kafkaLog;

    public PaymentProducer(KafkaTemplate<String, Payment> kafkaTemplate, KafkaLogProducer kafkaLog) {
        this.kafkaTemplate = kafkaTemplate;
        this.kafkaLog = kafkaLog;
    }

    public void sendPayment(Payment payment) {
        CompletableFuture<SendResult<String, Payment>> pendingResult = kafkaTemplate.send(TOPIC, payment.getPaymentId(), payment);
        pendingResult.whenComplete((r, e) -> {
            if (e != null) {
                log.error("Failed to send payment {}", payment.getPaymentId(), e);
                kafkaLog.error("Failed to publish payment " + payment.getPaymentId() + " to topic " + TOPIC + ": " + e.getMessage());
            } else {
                RecordMetadata metadata = r.getRecordMetadata();
                log.info("Sent payment {} to partition {} offset {}", payment.getPaymentId(), metadata.partition(), metadata.offset());
                kafkaLog.info("Payment " + payment.getPaymentId() + " published to topic " + TOPIC
                        + " - partition=" + metadata.partition() + " offset=" + metadata.offset());
            }
        });
    }
}
