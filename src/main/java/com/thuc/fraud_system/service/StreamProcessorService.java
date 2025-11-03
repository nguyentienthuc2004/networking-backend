package com.thuc.fraud_system.service;

import com.thuc.fraud_system.events.Transaction;
import com.thuc.fraud_system.payload.AlertPayload;
import com.thuc.fraud_system.payload.MetricsPayload;
import io.reactivex.Flowable;
import io.reactivex.processors.PublishProcessor;
import jakarta.annotation.PostConstruct;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.messaging.simp.SimpMessagingTemplate;
import org.springframework.stereotype.Service;

import java.util.*;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.DoubleAdder;

@Service
public class StreamProcessorService {

    private final PublishProcessor<Transaction> processor = PublishProcessor.create();
    private final KafkaTemplate<String, Transaction> kafkaTemplate;
    private final SimpMessagingTemplate simpMessagingTemplate;

    // metrics state
    private final AtomicLong totalTransactions = new AtomicLong(0);
    private final AtomicLong totalValid = new AtomicLong(0);
    private final DoubleAdder sumAmount = new DoubleAdder();
    private final AtomicReference<Double> maxAmount = new AtomicReference<>(0.0);
    private final Deque<String> recentAlerts = new ConcurrentLinkedDeque<>();
    private final PriorityQueue<Transaction> topKHeap =
            new PriorityQueue<>(Comparator.comparingDouble(Transaction::getAmount));
    private final int TOP_K = 5;
    private static final double ALERT_THRESHOLD = 10000.0;

    public StreamProcessorService(KafkaTemplate<String, Transaction> kafkaTemplate,
                                  SimpMessagingTemplate simpMessagingTemplate) {
        this.kafkaTemplate = kafkaTemplate;
        this.simpMessagingTemplate = simpMessagingTemplate;
    }

    /** Nhận transaction từ Kafka consumer hoặc controller test */
    public void onNextTransaction(Transaction tx) {
        if (tx != null) {
            processor.onNext(tx);
        }
    }

    /** Pipeline chính — xử lý realtime và publish tới UI */
    @PostConstruct
    public void initPipeline() {
        Flowable<Transaction> flow = processor
                .onBackpressureBuffer()
                .observeOn(io.reactivex.schedulers.Schedulers.computation()); // xử lý async

        flow
                .doOnNext(tx -> totalTransactions.incrementAndGet())
                // gom buffer 50 transaction rồi gửi 100ms 1 lần
                .buffer(50, 100, java.util.concurrent.TimeUnit.MILLISECONDS)
                .subscribe(
                        txList -> {
                            // gửi từng transaction trong buffer
                            txList.forEach(tx -> {
                                publishToChart(tx);
                                updateMetricsAndPublish(tx);
                                if (tx.getAmount() > ALERT_THRESHOLD) {
                                    handleAlert(tx);
                                }
                            });
                        },
                        Throwable::printStackTrace
                );
    }


    /** Gửi transaction thô cho UI để hiển thị chart realtime */
    private void publishToChart(Transaction tx) {
        simpMessagingTemplate.convertAndSend("/topic/transactions", tx);
    }

    /** Cập nhật metrics và gửi lên UI */
    private void updateMetricsAndPublish(Transaction tx) {
        totalValid.incrementAndGet();
        sumAmount.add(tx.getAmount());
        maxAmount.getAndUpdate(prev -> Math.max(prev, tx.getAmount()));

        synchronized (topKHeap) {
            if (topKHeap.size() < TOP_K) {
                topKHeap.offer(tx);
            } else if (topKHeap.peek().getAmount() < tx.getAmount()) {
                topKHeap.poll();
                topKHeap.offer(tx);
            }
        }

        MetricsPayload payload = buildMetrics();
        simpMessagingTemplate.convertAndSend("/topic/metrics", payload);
    }

    /** Xây payload metrics */
    private MetricsPayload buildMetrics() {
        MetricsPayload m = new MetricsPayload();
        m.totalTransactions = totalTransactions.get();
        m.totalValid = totalValid.get();
        m.sumAmount = sumAmount.doubleValue();
        m.maxAmount = maxAmount.get();
        m.avgAmount = m.totalValid == 0 ? 0 : m.sumAmount / m.totalValid;

        synchronized (topKHeap) {
            List<Transaction> list = new ArrayList<>(topKHeap);
            list.sort(Comparator.comparingDouble(Transaction::getAmount).reversed());
            m.topK = list;
        }

        m.recentAlerts = new ArrayList<>(recentAlerts);
        return m;
    }

    /** Phát cảnh báo khi giao dịch vượt ngưỡng */
    private void handleAlert(Transaction tx) {
        kafkaTemplate.send("fraud-alerts", tx.getTransactionId(), tx);
        String msg = "⚠️ ALERT user=" + tx.getUserId() +
                " | tx=" + tx.getTransactionId() +
                " | amount=" + tx.getAmount();
        recentAlerts.addFirst(msg);
        while (recentAlerts.size() > 50) recentAlerts.removeLast();

        simpMessagingTemplate.convertAndSend("/topic/alerts",
                new AlertPayload(tx.getTransactionId(), tx.getUserId(), tx.getAmount(),
                        "amount > " + ALERT_THRESHOLD));
    }
}
