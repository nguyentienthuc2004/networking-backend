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
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.DoubleAdder;

@Service
public class StreamProcessorService {

    private final PublishProcessor<Transaction> processor = PublishProcessor.create();
    private final KafkaTemplate<String, Transaction> kafkaTemplate;
    private final SimpMessagingTemplate simpMessagingTemplate;
    // Backpressure & throttling
    private final int MAX_BUFFER_SIZE = 500; // buffer tối đa
    private volatile boolean throttled = false;
    // Business metrics
    private final AtomicLong totalTransactions = new AtomicLong(0);
    private final AtomicLong totalValid = new AtomicLong(0);
    private final DoubleAdder sumAmount = new DoubleAdder();
    private final AtomicReference<Double> maxAmount = new AtomicReference<>(0.0);
    private final PriorityQueue<Transaction> topKHeap =
            new PriorityQueue<>(Comparator.comparingDouble(Transaction::getAmount));
    private final int TOP_K = 5;
    private final ConcurrentLinkedDeque<String> recentAlerts = new ConcurrentLinkedDeque<>();

    // Performance metrics
    private final AtomicLong totalProcessedTransactions = new AtomicLong(0);
    private final AtomicLong lastWindowTimeMs = new AtomicLong(System.currentTimeMillis());
    private final DoubleAdder totalProcessingNanos = new DoubleAdder();
    private final AtomicLong processingCount = new AtomicLong(0);

    // Alert counter
    private final AtomicLong totalAlerts = new AtomicLong(0);
    private static final double ALERT_THRESHOLD = 10000.0;

    public StreamProcessorService(KafkaTemplate<String, Transaction> kafkaTemplate,
                                  SimpMessagingTemplate simpMessagingTemplate) {
        this.kafkaTemplate = kafkaTemplate;
        this.simpMessagingTemplate = simpMessagingTemplate;
    }

    /** Nhận transaction từ Kafka consumer hoặc controller test */
    public void onNextTransaction(Transaction tx) {
        if (tx != null) {
            publishToChart(tx);   // gửi realtime cho chart
            totalTransactions.incrementAndGet();
            processor.onNext(tx); // gửi vào pipeline xử lý
        }
    }

    /** Pipeline xử lý chính */
    @PostConstruct
    public void initPipeline() {
        Flowable<Transaction> flow = processor
                .observeOn(io.reactivex.schedulers.Schedulers.computation());

        flow
                .onBackpressureBuffer(MAX_BUFFER_SIZE,()->{
                    throttled = true;

                })
                .buffer(50, 100, TimeUnit.MILLISECONDS)
                .subscribe(txList -> {
                    long nowMs = System.currentTimeMillis();
                    int processed = txList.size();

                    totalProcessedTransactions.addAndGet(processed);

                    long last = lastWindowTimeMs.getAndSet(nowMs);
                    long deltaMs = nowMs - last;
                    double windowThroughput = deltaMs > 0 ? (processed * 1000.0) / deltaMs : 0.0;

                    for (Transaction tx : txList) {
                        long startNs = System.nanoTime();
                        try {
                            updateMetricsAndPublish(tx);
                            if (tx.getAmount() > ALERT_THRESHOLD) {
                                handleAlert(tx);
                            }
                        } catch (Exception e) {
                            e.printStackTrace();
                        } finally {
                            long endNs = System.nanoTime();
                            totalProcessingNanos.add((double) (endNs - startNs));
                            processingCount.incrementAndGet();
                        }
                    }

                    publishPerformanceMetrics(windowThroughput);
                    publishAlertStats();
                }, Throwable::printStackTrace);
    }

    /** Gửi transaction thô cho chart realtime */
    private void publishToChart(Transaction tx) {
        CompletableFuture.runAsync(() -> {
            try {
                simpMessagingTemplate.convertAndSend("/topic/transactions", tx);
            } catch (Exception e) {
                e.printStackTrace();
            }
        });
    }

    /** Cập nhật business metrics */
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
        CompletableFuture.runAsync(() ->
                simpMessagingTemplate.convertAndSend("/topic/metrics", payload));
    }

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

    /** Xử lý alert transaction */
    private void handleAlert(Transaction tx) {
        try {
            kafkaTemplate.send("fraud-alerts", tx.getTransactionId(), tx);
        } catch (Exception e) {
            e.printStackTrace();
        }

        totalAlerts.incrementAndGet();

        String msg = "⚠️ ALERT user=" + tx.getUserId() +
                " | tx=" + tx.getTransactionId() +
                " | amount=" + tx.getAmount();
        recentAlerts.addFirst(msg);
        while (recentAlerts.size() > 50) recentAlerts.removeLast();

        CompletableFuture.runAsync(() -> {
            try {
                simpMessagingTemplate.convertAndSend("/topic/alerts",
                        new AlertPayload(tx.getTransactionId(), tx.getUserId(), tx.getAmount(),
                                "amount > " + ALERT_THRESHOLD));
            } catch (Exception e) {
                e.printStackTrace();
            }
        });
    }

    /** Publish performance metrics (3 số đo) */
    private void publishPerformanceMetrics(double latestWindowThroughput) {
        long totalProcessed = totalProcessedTransactions.get();
        long totalIngested = totalTransactions.get();
        long pending = Math.max(0, totalIngested - totalProcessed);

        long procCount = processingCount.get();
        double avgProcessingMs = procCount > 0 ? (totalProcessingNanos.doubleValue() / procCount) / 1_000_000.0 : 0.0;

        Map<String, Object> perf = new HashMap<>();
        perf.put("timestamp", System.currentTimeMillis());
        perf.put("throughputWindowTxPerSec", latestWindowThroughput);
        perf.put("pending", pending);
        perf.put("avgProcessingMs", avgProcessingMs);

        CompletableFuture.runAsync(() -> {
            try {
                simpMessagingTemplate.convertAndSend("/topic/performance", perf);
            } catch (Exception e) {
                e.printStackTrace();
            }
        });
    }

    /** Publish tổng số alert */
    private void publishAlertStats() {
        Map<String, Object> alertStats = new HashMap<>();
        alertStats.put("totalAlerts", totalAlerts.get());

        CompletableFuture.runAsync(() -> {
            try {
                simpMessagingTemplate.convertAndSend("/topic/alertStats", alertStats);
            } catch (Exception e) {
                e.printStackTrace();
            }
        });
    }
}
