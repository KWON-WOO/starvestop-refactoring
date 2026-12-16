package com.allforone.starvestop.domain.notification.service;

import com.allforone.starvestop.domain.notification.dto.ClaimedNotificationJob;
import com.allforone.starvestop.domain.notification.dto.FcmMessageResult;
import com.allforone.starvestop.domain.notification.dto.NotificationDispatchSummary;
import com.allforone.starvestop.domain.notification.dto.NotificationJobCreateDto;
import com.allforone.starvestop.domain.notification.dto.NotificationTargetDto;
import com.allforone.starvestop.domain.notification.dto.PreloadResult;
import com.allforone.starvestop.domain.notification.dto.ZombieRecoveryResult;
import com.allforone.starvestop.domain.notification.entity.NotificationJob;
import com.allforone.starvestop.domain.notification.enums.DayBit;
import com.allforone.starvestop.domain.notification.enums.JobStatus;
import com.allforone.starvestop.domain.notification.repository.NotificationJobJdbcRepository;
import com.allforone.starvestop.domain.notification.repository.NotificationJobRepository;
import com.allforone.starvestop.domain.notification.repository.UserNotificationRepository;
import com.allforone.starvestop.domain.subscription.entity.SubscriptionTime;
import com.allforone.starvestop.domain.subscription.repository.SubscriptionTimeRepository;
import com.google.firebase.messaging.Message;
import com.google.firebase.messaging.Notification;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Clock;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

@Slf4j
@Service
public class NotificationJobService {

    static final int BATCH_SIZE = 500;
    static final int PRELOAD_PAGE_SIZE = 5000;
    private static final Set<String> INVALID_TOKEN_ERROR_CODES = Set.of("UNREGISTERED", "INVALID_ARGUMENT");

    private final ClearNotificationTokenService clearTokenService;
    private final UserNotificationRepository userNotificationRepository;
    private final NotificationJobJdbcRepository notificationJobJdbcRepository;
    private final NotificationJobRepository notificationJobRepository;
    private final SubscriptionTimeRepository subscriptionTimeRepository;
    private final NotificationJobStateService stateService;
    private final FcmSender fcmSender;
    private final Executor fcmThreadPool;
    private final Clock clock;
    private final Semaphore inFlightSemaphore;
    private final int zombieTimeoutMinutes;
    private final int maxRetryCount;
    private final long retryBackoffMinutes;
    private final long batchTimeoutSeconds;

    @Autowired
    public NotificationJobService(
            ClearNotificationTokenService clearTokenService,
            UserNotificationRepository userNotificationRepository,
            NotificationJobJdbcRepository notificationJobJdbcRepository,
            NotificationJobRepository notificationJobRepository,
            SubscriptionTimeRepository subscriptionTimeRepository,
            NotificationJobStateService stateService,
            FcmSender fcmSender,
            @Qualifier("fcmThreadPool") Executor fcmThreadPool,
            Clock clock,
            @Value("${fcm.async.max-in-flight:20}") int maxInFlightBatches,
            @Value("${fcm.zombie.timeout-minutes:10}") int zombieTimeoutMinutes,
            @Value("${fcm.zombie.max-retry-count:3}") int maxRetryCount,
            @Value("${fcm.retry.backoff-minutes:1}") long retryBackoffMinutes,
            @Value("${fcm.async.batch-timeout-seconds:30}") long batchTimeoutSeconds
    ) {
        this.clearTokenService = clearTokenService;
        this.userNotificationRepository = userNotificationRepository;
        this.notificationJobJdbcRepository = notificationJobJdbcRepository;
        this.notificationJobRepository = notificationJobRepository;
        this.subscriptionTimeRepository = subscriptionTimeRepository;
        this.stateService = stateService;
        this.fcmSender = fcmSender;
        this.fcmThreadPool = fcmThreadPool;
        this.clock = clock;
        this.inFlightSemaphore = new Semaphore(Math.max(1, maxInFlightBatches));
        this.zombieTimeoutMinutes = zombieTimeoutMinutes;
        this.maxRetryCount = maxRetryCount;
        this.retryBackoffMinutes = retryBackoffMinutes;
        this.batchTimeoutSeconds = Math.max(1L, batchTimeoutSeconds);
    }

    public PreloadResult preload(long cursorId) {
        LocalDate today = LocalDate.now(clock);
        int dayBit = DayBit.of(today.getDayOfWeek());

        List<NotificationTargetDto> targetList =
                userNotificationRepository.findByTargetList(dayBit, cursorId, PRELOAD_PAGE_SIZE);

        if (targetList.isEmpty()) {
            return new PreloadResult(Collections.emptyList(), 0);
        }

        List<Long> subscriptionIdList = targetList.stream()
                .map(NotificationTargetDto::subscriptionId)
                .distinct()
                .toList();

        List<SubscriptionTime> times = subscriptionTimeRepository.findBySubscriptionIdIn(subscriptionIdList);
        Map<Long, List<SubscriptionTime>> timeMap = times.stream()
                .collect(Collectors.groupingBy(t -> t.getSubscription().getId()));

        List<NotificationJobCreateDto> dtoList = targetList.stream()
                .flatMap(t -> timeMap.getOrDefault(t.subscriptionId(), Collections.emptyList()).stream()
                        .map(st -> {
                            LocalDateTime targetTime = LocalDateTime.of(today, st.getPickupTime()).minusMinutes(30);
                            return new NotificationJobCreateDto(
                                    t.userId(), t.token(), t.subscriptionName(), targetTime
                            );
                        }))
                .filter(j -> j.token() != null && !j.token().isBlank())
                .toList();

        long nextCursor = targetList.get(targetList.size() - 1).cursorId();
        if (nextCursor <= cursorId) {
            nextCursor = 0;
        }

        return new PreloadResult(dtoList, nextCursor);
    }

    @Transactional
    public void saveJobList(List<NotificationJobCreateDto> dtoList) {
        if (!dtoList.isEmpty()) {
            List<NotificationJob> jobList = dtoList.stream()
                    .map(dto -> new NotificationJob(dto.userId(), dto.token(), dto.subscriptionName(), dto.targetTime()))
                    .toList();

            notificationJobJdbcRepository.bulkInsertIgnore(jobList);
        }
    }

    /**
     * 운영 스케줄러가 호출하는 비동기 배치 발송 진입점.
     * - DB 선점(PENDING -> PROCESSING)과 결과 반영은 NotificationJobStateService의 짧은 트랜잭션으로 분리해
     *   FCM 네트워크 I/O 중 DB 커넥션을 점유하지 않는다.
     * - Semaphore로 동시 진행 중인 배치 수(maxInFlightBatches)를 제한해 메모리·커넥션 풀·FCM 호출 폭주를 막는다.
     * - 전달 보장 정책: 외부 FCM API와 DB 간 2PC가 불가능하므로 At-least-once(누락 방지 우선)를 채택하되,
     *   최대 재시도 횟수(maxRetryCount)와 좀비 복구 주기로 중복·무한 재시도를 제한한다.
     */
    public NotificationDispatchSummary sendNotificationJob(LocalDateTime now) {
        long startTime = System.currentTimeMillis();
        List<CompletableFuture<Void>> inFlightFutures = new ArrayList<>();
        BatchCounters counters = new BatchCounters();

        try {
            while (true) {
                try {
                    inFlightSemaphore.acquire();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    log.warn("[FCM] 비동기 발송 루프 인터럽트 감지 - 진행 중인 배치 완료 대기 후 종료");
                    break;
                }

                List<ClaimedNotificationJob> claimedJobs;
                try {
                    claimedJobs = stateService.claimPendingBatch(now, BATCH_SIZE);
                } catch (RuntimeException e) {
                    inFlightSemaphore.release();
                    throw e;
                }

                if (claimedJobs.isEmpty()) {
                    inFlightSemaphore.release();
                    break;
                }

                counters.batchCount.incrementAndGet();
                counters.totalDispatched.addAndGet(claimedJobs.size());
                List<Message> messages = toMessages(claimedJobs);

                CompletableFuture<List<FcmMessageResult>> sendFuture;
                try {
                    sendFuture = fcmSender.sendAllAsync(messages);
                } catch (RuntimeException e) {
                    try {
                        handleBatchFailure(claimedJobs, e, counters);
                    } finally {
                        inFlightSemaphore.release();
                    }
                    continue;
                }

                CompletableFuture<Void> completionFuture = sendFuture
                        .orTimeout(batchTimeoutSeconds, TimeUnit.SECONDS)
                        .handleAsync((results, ex) -> {
                            try {
                                if (ex != null) {
                                    handleBatchFailure(claimedJobs, ex, counters);
                                } else if (results == null || results.size() != claimedJobs.size()) {
                                    handleBatchFailure(
                                            claimedJobs,
                                            new IllegalStateException(
                                                    "FCM 결과 건수 불일치: expected=" + claimedJobs.size()
                                                            + ", actual=" + (results == null ? "null" : results.size())
                                            ),
                                            counters
                                    );
                                } else {
                                    handleBatchSuccess(claimedJobs, results, counters);
                                }
                            } catch (Exception callbackError) {
                                log.error("[FCM] 배치 결과 반영 중 예기치 못한 오류 발생 (size={})", claimedJobs.size(), callbackError);
                            } finally {
                                inFlightSemaphore.release();
                            }
                            return null;
                        }, fcmThreadPool);

                inFlightFutures.add(completionFuture);
            }
        } finally {
            if (!inFlightFutures.isEmpty()) {
                CompletableFuture.allOf(inFlightFutures.toArray(CompletableFuture[]::new)).join();
            }
        }

        long elapsedMs = System.currentTimeMillis() - startTime;
        NotificationDispatchSummary summary = counters.toSummary(elapsedMs);
        if (summary.totalDispatched() > 0) {
            log.info(
                    "[FCM] 비동기 발송 완료 - batches={}, total={}, success={}, invalidToken={}, retried={}, failed={}, elapsed={}ms",
                    summary.batchCount(), summary.totalDispatched(), summary.successCount(),
                    summary.invalidTokenCount(), summary.retriedCount(), summary.failedCount(), summary.elapsedMs()
            );
        }
        return summary;
    }

    /**
     * 로컬/벤치마크 테스트 엔드포인트 호환 메서드. 운영 비동기 발송 경로와 동일한 메서드를 사용한다.
     */
    public NotificationDispatchSummary asyncTest(LocalDateTime now) {
        return sendNotificationJob(now);
    }

    /**
     * 동기 vs 비동기 비교 검증용 동기 배치 발송 메서드.
     */
    public NotificationDispatchSummary syncTest(LocalDateTime now) {
        long startTime = System.currentTimeMillis();
        BatchCounters counters = new BatchCounters();

        while (true) {
            List<ClaimedNotificationJob> claimedJobs = stateService.claimPendingBatch(now, BATCH_SIZE);
            if (claimedJobs.isEmpty()) {
                break;
            }

            counters.batchCount.incrementAndGet();
            counters.totalDispatched.addAndGet(claimedJobs.size());
            List<Message> messages = toMessages(claimedJobs);

            try {
                List<FcmMessageResult> results = fcmSender.sendAllSync(messages);
                if (results == null || results.size() != claimedJobs.size()) {
                    handleBatchFailure(
                            claimedJobs,
                            new IllegalStateException("FCM 동기 결과 건수 불일치"),
                            counters
                    );
                } else {
                    handleBatchSuccess(claimedJobs, results, counters);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                handleBatchFailure(claimedJobs, e, counters);
                break;
            } catch (Exception e) {
                handleBatchFailure(claimedJobs, e, counters);
                break;
            }
        }

        long elapsedMs = System.currentTimeMillis() - startTime;
        NotificationDispatchSummary summary = counters.toSummary(elapsedMs);
        log.info(
                "[FCM] 동기 발송 완료 - batches={}, total={}, success={}, invalidToken={}, retried={}, failed={}, elapsed={}ms",
                summary.batchCount(), summary.totalDispatched(), summary.successCount(),
                summary.invalidTokenCount(), summary.retriedCount(), summary.failedCount(), summary.elapsedMs()
        );
        return summary;
    }

    @Transactional
    public int deleteOldJobs(List<JobStatus> jobStatusList, LocalDateTime cutoff) {
        return notificationJobRepository.deleteOldJobs(jobStatusList, cutoff);
    }

    public ZombieRecoveryResult recoverZombieJobs(LocalDateTime now) {
        ZombieRecoveryResult result = stateService.recoverZombieJobs(now, zombieTimeoutMinutes, maxRetryCount);
        if (result.totalRecovered() > 0) {
            log.warn(
                    "[FCM] 좀비 작업 복구 완료 - requeued(PENDING)={}, exhausted(FAILED)={}",
                    result.requeuedCount(), result.failedCount()
            );
        }
        return result;
    }

    private void handleBatchSuccess(
            List<ClaimedNotificationJob> claimedJobs,
            List<FcmMessageResult> results,
            BatchCounters counters
    ) {
        List<Long> successIds = new ArrayList<>();
        List<Long> invalidTokenIds = new ArrayList<>();
        Set<String> invalidTokens = new LinkedHashSet<>();
        List<Long> retryIds = new ArrayList<>();
        List<Long> failedIds = new ArrayList<>();

        for (int i = 0; i < claimedJobs.size(); i++) {
            ClaimedNotificationJob job = claimedJobs.get(i);
            FcmMessageResult result = results.get(i);

            if (result != null && result.isSuccessful()) {
                successIds.add(job.id());
            } else if (result != null && isInvalidTokenError(result.getErrorCode())) {
                invalidTokenIds.add(job.id());
                invalidTokens.add(job.token());
            } else if (job.retryCount() + 1 < maxRetryCount) {
                retryIds.add(job.id());
            } else {
                failedIds.add(job.id());
            }
        }

        LocalDateTime completedAt = LocalDateTime.now(clock);
        LocalDateTime nextRetryAt = completedAt.plusMinutes(retryBackoffMinutes);

        stateService.recordBatchOutcome(successIds, invalidTokenIds, retryIds, failedIds, completedAt, nextRetryAt);

        counters.successCount.addAndGet(successIds.size());
        counters.invalidTokenCount.addAndGet(invalidTokenIds.size());
        counters.retriedCount.addAndGet(retryIds.size());
        counters.failedCount.addAndGet(failedIds.size());

        cleanupInvalidTokensSafely(invalidTokens);
    }

    private void handleBatchFailure(
            List<ClaimedNotificationJob> claimedJobs,
            Throwable cause,
            BatchCounters counters
    ) {
        log.error("[FCM] 배치 발송 실패로 상태 복구 진행 (size={})", claimedJobs.size(), cause);

        List<Long> retryIds = new ArrayList<>();
        List<Long> failedIds = new ArrayList<>();
        for (ClaimedNotificationJob job : claimedJobs) {
            if (job.retryCount() + 1 < maxRetryCount) {
                retryIds.add(job.id());
            } else {
                failedIds.add(job.id());
            }
        }

        LocalDateTime completedAt = LocalDateTime.now(clock);
        LocalDateTime nextRetryAt = completedAt.plusMinutes(retryBackoffMinutes);

        stateService.recordBatchOutcome(
                List.of(),
                List.of(),
                retryIds,
                failedIds,
                completedAt,
                nextRetryAt
        );

        counters.retriedCount.addAndGet(retryIds.size());
        counters.failedCount.addAndGet(failedIds.size());
    }

    private void cleanupInvalidTokensSafely(Set<String> invalidTokens) {
        if (invalidTokens.isEmpty()) {
            return;
        }
        try {
            clearTokenService.invalidToken(new ArrayList<>(invalidTokens));
        } catch (Exception e) {
            // 무효 토큰 삭제 실패가 이미 확정된 알림 발송 결과 반영을 망치지 않도록 격리한다.
            log.error("[FCM] 무효 토큰 정리 실패 (count={})", invalidTokens.size(), e);
        }
    }

    private boolean isInvalidTokenError(String errorCode) {
        return errorCode != null && INVALID_TOKEN_ERROR_CODES.contains(errorCode);
    }

    private List<Message> toMessages(List<ClaimedNotificationJob> jobs) {
        return jobs.stream()
                .map(job -> Message.builder()
                        .setToken(job.token())
                        .setNotification(Notification.builder()
                                .setTitle("Starve stop")
                                .setBody(job.subscriptionName() + " 상품 픽업 30분 전입니다")
                                .build())
                        .build())
                .toList();
    }

    private static final class BatchCounters {
        private final AtomicInteger batchCount = new AtomicInteger();
        private final AtomicInteger totalDispatched = new AtomicInteger();
        private final AtomicInteger successCount = new AtomicInteger();
        private final AtomicInteger invalidTokenCount = new AtomicInteger();
        private final AtomicInteger retriedCount = new AtomicInteger();
        private final AtomicInteger failedCount = new AtomicInteger();

        private NotificationDispatchSummary toSummary(long elapsedMs) {
            return new NotificationDispatchSummary(
                    batchCount.get(),
                    totalDispatched.get(),
                    successCount.get(),
                    invalidTokenCount.get(),
                    retriedCount.get(),
                    failedCount.get(),
                    elapsedMs
            );
        }
    }
}
