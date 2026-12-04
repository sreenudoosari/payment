package com.myapp.payment.consumer;

import com.myapp.orders.dto.Order;
import com.myapp.payment.dto.Payment;
import com.myapp.payment.log.KafkaLogProducer;
import com.myapp.payment.producer.PaymentProducer;
import lombok.RequiredArgsConstructor;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@RequiredArgsConstructor
@Component
public class OrderConsumer {

    private final PaymentProducer paymentProducer;
    private final KafkaLogProducer kafkaLog;

    @KafkaListener(topics = "order-created", groupId = "payment")
    public void listenOrderCreated(Order order) {
        kafkaLog.info("Payment processing started for order: " + order.getOrderId()
                + ", customerId=" + order.getCustomerId()
                + ", total=" + order.getTotal());
        System.out.println("Received Message in group payment: " + order.getOrderId());
        final Payment payment = new Payment(order.getOrderId(), order.getOrderId(), "SUCCESS");
        kafkaLog.info("Payment created for order: " + order.getOrderId() + " with status: SUCCESS");
        paymentProducer.sendPayment(payment);
    }
}
