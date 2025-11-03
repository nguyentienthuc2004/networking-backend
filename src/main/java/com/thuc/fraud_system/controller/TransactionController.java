package com.thuc.fraud_system.controller;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.thuc.fraud_system.events.Transaction;
import com.thuc.fraud_system.publisher.KafkaMessagePublisher;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.time.LocalDateTime;
import java.util.Random;

@RestController
@RequestMapping("/api/transactions")
public class TransactionController {

    private final KafkaMessagePublisher kafkaMessagePublisher;

    public TransactionController(KafkaMessagePublisher kafkaMessagePublisher) {
        this.kafkaMessagePublisher = kafkaMessagePublisher;
    }

    @PostMapping
    public String sendTransaction() throws Exception {

        for (int i = 0; i < 10000; i++) {

            String transactionId = "txn-" + System.currentTimeMillis() + "-" + i;
            double amount = 8000 + new Random().nextDouble() * (11000 - 8000);

            Transaction txn = new Transaction(
                    transactionId,
                    "USER_" + i,
                    amount,
                    LocalDateTime.now().toString());

            kafkaMessagePublisher.sendEvents(txn);

            // Delay 50ms giữa các message
            Thread.sleep(10);
        }

        return "✅ Transaction sent to Kafka!";
    }
}