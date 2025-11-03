package com.thuc.fraud_system.events;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@AllArgsConstructor
@NoArgsConstructor
public class Transaction {
    String transactionId;
    String userId;
    double amount;
    String timestamp;
}
