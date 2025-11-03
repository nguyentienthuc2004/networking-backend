package com.thuc.fraud_system.payload;

import com.thuc.fraud_system.events.Transaction;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.List;

@Data
@AllArgsConstructor
@NoArgsConstructor
public class MetricsPayload {
    public long totalValid;
    public double maxAmount;
    public double avgAmount;
    public double sumAmount;
    public List<Transaction> topK; // top K giao dịch theo amount
    public List<String> recentAlerts; // logs
    public long totalTransactions;
}
