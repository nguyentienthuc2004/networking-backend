package com.thuc.fraud_system.consumer;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.thuc.fraud_system.events.Transaction;
import com.thuc.fraud_system.service.StreamProcessorService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Service;

@Service
public class KafkaMessageConsumer {
    private static final Logger log = LoggerFactory.getLogger(KafkaMessageConsumer.class);
    private final ObjectMapper objectMapper = new ObjectMapper();
    private final StreamProcessorService streamProcessorService;

    public KafkaMessageConsumer(StreamProcessorService streamProcessorService) {
        this.streamProcessorService = streamProcessorService;
    }

    @KafkaListener(topics = "transactions-1", groupId = "demo")
    public void consumeEvents(Transaction transaction,
                              @Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
                              @Header(KafkaHeaders.OFFSET) long offset) {
        try {
            log.debug("📥 Received: {} from topic={} offset={}",
                    objectMapper.writeValueAsString(transaction), topic, offset);

            // ✅ Đẩy vào pipeline RxJava để xử lý và publish ra UI
            streamProcessorService.onNextTransaction(transaction);

        } catch (JsonProcessingException e) {
            log.error("❌ Error parsing transaction JSON", e);
        }
    }
}
