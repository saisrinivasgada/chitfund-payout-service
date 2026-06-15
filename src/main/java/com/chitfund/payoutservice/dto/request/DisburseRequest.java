package com.chitfund.payoutservice.dto.request;

import com.chitfund.payoutservice.domain.enums.DisbursementMode;
import jakarta.validation.constraints.NotNull;
import lombok.Data;

@Data
public class DisburseRequest {

    @NotNull
    private DisbursementMode disbursementMode;

    // Required for UPI, BANK_TRANSFER, CHEQUE. Optional for CASH.
    // UPI → transaction ID, BANK_TRANSFER → UTR, CHEQUE → cheque number
    private String referenceNumber;

    private String notes;
}
