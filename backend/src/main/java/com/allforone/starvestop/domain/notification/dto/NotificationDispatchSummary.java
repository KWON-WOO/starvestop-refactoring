package com.allforone.starvestop.domain.notification.dto;

public record NotificationDispatchSummary(
        int batchCount,
        int totalDispatched,
        int successCount,
        int invalidTokenCount,
        int retriedCount,
        int failedCount,
        long elapsedMs
) {
}
