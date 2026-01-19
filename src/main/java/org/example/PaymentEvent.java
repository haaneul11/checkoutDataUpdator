package org.example;

import lombok.Data;

import java.util.Date;

@Data
public class PaymentEvent {
    private Long paymentTransactionId;
    private Long checkoutId;
    private String paymentStatus;
    private Date paymentTransactionDt;
}
