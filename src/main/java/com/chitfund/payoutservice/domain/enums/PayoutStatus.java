package com.chitfund.payoutservice.domain.enums;

public enum PayoutStatus {
    PENDING,    // winner announced, funds not yet disbursed — admin is segregating the amount
    DISBURSED,  // money transferred to the winner
    CANCELLED   // payout cancelled (rare — e.g. winner declined, chit cancelled)
}
