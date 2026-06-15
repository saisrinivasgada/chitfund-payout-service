package com.chitfund.payoutservice.kafka;

import com.chitfund.common.event.KafkaTopics;
import com.chitfund.common.event.PayoutCreatedEvent;
import com.chitfund.common.event.PayoutDisbursedEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

@Component
@RequiredArgsConstructor
@Slf4j
public class PayoutEventPublisher {

    private final KafkaTemplate<String, Object> kafkaTemplate;

    public void publish(PayoutCreatedEvent event) {
        send(KafkaTopics.PAYOUT_CREATED, event.payoutId(), event);
    }

    public void publish(PayoutDisbursedEvent event) {
        send(KafkaTopics.PAYOUT_DISBURSED, event.payoutId(), event);
    }

    private void send(String topic, String key, Object event) {
        try {
            kafkaTemplate.send(topic, key, event);
            log.debug("Published {} to topic {}", event.getClass().getSimpleName(), topic);
        } catch (Exception e) {
            log.warn("Failed to publish {} to topic {}: {}", event.getClass().getSimpleName(), topic, e.getMessage());
        }
    }
}
