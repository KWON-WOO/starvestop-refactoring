package com.allforone.starvestop.domain.notification.service;

import com.allforone.starvestop.domain.notification.dto.ClaimedNotificationJob;
import com.allforone.starvestop.domain.notification.dto.ZombieRecoveryResult;
import com.allforone.starvestop.domain.notification.entity.NotificationJob;
import com.allforone.starvestop.domain.notification.enums.JobStatus;
import com.allforone.starvestop.domain.notification.repository.NotificationJobRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.data.domain.PageRequest;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.LocalDateTime;
import java.util.List;

/**
 * 알림 발송 작업의 DB 상태 전이를 짧은 트랜잭션으로 분리해 담당한다.
 * 외부 FCM 네트워크 I/O 동안 DB 커넥션을 점유하지 않도록 NotificationJobService에서 분리했다.
 */
@Service
@RequiredArgsConstructor
public class NotificationJobStateService {

    private final NotificationJobRepository notificationJobRepository;

    @Transactional
    public List<ClaimedNotificationJob> claimPendingBatch(LocalDateTime now, int batchSize) {
        List<NotificationJob> jobs = notificationJobRepository.findClaimableJobs(
                JobStatus.PENDING,
                now,
                PageRequest.of(0, batchSize)
        );
        if (jobs.isEmpty()) {
            return List.of();
        }

        List<Long> ids = jobs.stream()
                .map(NotificationJob::getId)
                .toList();

        notificationJobRepository.markProcessingByIds(
                ids,
                JobStatus.PENDING,
                JobStatus.PROCESSING,
                now
        );

        return jobs.stream()
                .map(ClaimedNotificationJob::from)
                .toList();
    }

    @Transactional
    public void recordBatchOutcome(
            List<Long> successIds,
            List<Long> invalidTokenIds,
            List<Long> retryIds,
            List<Long> failedIds,
            LocalDateTime completedAt,
            LocalDateTime nextRetryAt
    ) {
        if (!successIds.isEmpty()) {
            notificationJobRepository.updateTerminalStatusByIds(
                    successIds,
                    JobStatus.PROCESSING,
                    JobStatus.SUCCESS,
                    completedAt
            );
        }
        if (!invalidTokenIds.isEmpty()) {
            notificationJobRepository.updateTerminalStatusByIds(
                    invalidTokenIds,
                    JobStatus.PROCESSING,
                    JobStatus.INVALID_TOKEN,
                    completedAt
            );
        }
        if (!retryIds.isEmpty()) {
            notificationJobRepository.requeueForRetryByIds(
                    retryIds,
                    JobStatus.PROCESSING,
                    JobStatus.PENDING,
                    nextRetryAt,
                    completedAt
            );
        }
        if (!failedIds.isEmpty()) {
            notificationJobRepository.markFailedWithRetryIncrementByIds(
                    failedIds,
                    JobStatus.PROCESSING,
                    JobStatus.FAILED,
                    completedAt
            );
        }
    }

    @Transactional
    public ZombieRecoveryResult recoverZombieJobs(LocalDateTime now, int timeoutMinutes, int maxRetryCount) {
        LocalDateTime cutoff = now.minusMinutes(timeoutMinutes);

        // 재시도 한도에 도달한 좀비 작업을 먼저 FAILED로 확정하고, 나머지만 PENDING으로 되돌린다.
        int failedCount = notificationJobRepository.failExhaustedZombieJobs(
                JobStatus.PROCESSING,
                JobStatus.FAILED,
                cutoff,
                maxRetryCount,
                now
        );
        int requeuedCount = notificationJobRepository.requeueZombieJobs(
                JobStatus.PROCESSING,
                JobStatus.PENDING,
                cutoff,
                maxRetryCount,
                now
        );
        return new ZombieRecoveryResult(requeuedCount, failedCount);
    }
}
