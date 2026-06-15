package com.chitfund.payoutservice.repository;

import com.chitfund.payoutservice.domain.Payout;
import com.chitfund.payoutservice.domain.enums.PayoutStatus;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

public interface PayoutRepository extends JpaRepository<Payout, UUID> {

    boolean existsByChitIdAndMonthNumber(UUID chitId, int monthNumber);

    Optional<Payout> findByChitIdAndMonthNumber(UUID chitId, int monthNumber);

    // Admin dashboard: all PENDING payouts — needs to disburse these
    List<Payout> findByStatusOrderByCreatedAtAsc(PayoutStatus status);

    // Per-chit view: shows the full disbursement history for a chit
    List<Payout> findByChitIdOrderByMonthNumberAsc(UUID chitId);

    // Member's winning history across all chits
    List<Payout> findByMemberIdOrderByCreatedAtDesc(UUID memberId);
}
