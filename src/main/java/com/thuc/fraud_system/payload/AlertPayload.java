package com.thuc.fraud_system.payload;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@AllArgsConstructor
@NoArgsConstructor
public class AlertPayload {
    public String transactionId;
    public String userId;
    public double amount;
    public String reason;

}