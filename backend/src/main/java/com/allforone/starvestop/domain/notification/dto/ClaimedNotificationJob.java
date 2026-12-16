package com.allforone.starvestop.domain.notification.dto;

import com.allforone.starvestop.domain.notification.entity.NotificationJob;

public record ClaimedNotificationJob(
        Long id,
        String token,
        String subscriptionName,
        int retryCount
) {
    public static ClaimedNotificationJob from(NotificationJob job) {
        return new ClaimedNotificationJob(
                job.getId(),
                job.getToken(),
                job.getSubscriptionName(),
                job.getRetryCount()
        );
    }
}
