package com.allforone.starvestop.domain.notification.dto;

public record ZombieRecoveryResult(
        int requeuedCount,
        int failedCount
) {
    public int totalRecovered() {
        return requeuedCount + failedCount;
    }
}
