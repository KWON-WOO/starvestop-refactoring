package com.allforone.starvestop.domain.notification.service;

import com.allforone.starvestop.domain.notification.dto.ClaimedNotificationJob;
import com.allforone.starvestop.domain.notification.dto.FcmMessageResult;
import com.allforone.starvestop.domain.notification.dto.NotificationDispatchSummary;
import com.allforone.starvestop.domain.notification.repository.NotificationJobJdbcRepository;
import com.allforone.starvestop.domain.notification.repository.NotificationJobRepository;
import com.allforone.starvestop.domain.notification.repository.UserNotificationRepository;
import com.allforone.starvestop.domain.subscription.repository.SubscriptionTimeRepository;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;

import java.time.Clock;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class NotificationJobServiceTest {

    private static final ZoneId KST = ZoneId.of("Asia/Seoul");
    private static final LocalDateTime FIXED_NOW = LocalDateTime.of(2026, 5, 1, 12, 0, 0);

    @Mock
    private ClearNotificationTokenService clearTokenService;

    @Mock
    private UserNotificationRepository userNotificationRepository;

    @Mock
    private NotificationJobJdbcRepository notificationJobJdbcRepository;

    @Mock
    private NotificationJobRepository notificationJobRepository;

    @Mock
    private SubscriptionTimeRepository subscriptionTimeRepository;

    @Mock
    private NotificationJobStateService stateService;

    @Mock
    private FcmSender fcmSender;

    private ThreadPoolTaskExecutor fcmThreadPool;
    private Clock fixedClock;

    @BeforeEach
    void setUp() {
        fcmThreadPool = new ThreadPoolTaskExecutor();
        fcmThreadPool.setCorePoolSize(8);
        fcmThreadPool.setMaxPoolSize(8);
        fcmThreadPool.setQueueCapacity(32);
        fcmThreadPool.setRejectedExecutionHandler(new ThreadPoolExecutor.CallerRunsPolicy());
        fcmThreadPool.setThreadNamePrefix("FCM-Async-");
        fcmThreadPool.initialize();

        fixedClock = Clock.fixed(FIXED_NOW.atZone(KST).toInstant(), KST);
    }

    @AfterEach
    void tearDown() {
        fcmThreadPool.shutdown();
    }

    private NotificationJobService createService(int maxInFlight) {
        return new NotificationJobService(
                clearTokenService,
                userNotificationRepository,
                notificationJobJdbcRepository,
                notificationJobRepository,
                subscriptionTimeRepository,
                stateService,
                fcmSender,
                fcmThreadPool,
                fixedClock,
                maxInFlight,
                10,
                3,
                1L
        );
    }

    @Test
    @DisplayName("성공·무효토큰(UNREGISTERED/INVALID_ARGUMENT)·일시실패·최대재시도초과를 분류해 반영하고 전용 fcmThreadPool을 사용한다")
    void sendNotificationJob_classifiesAllOutcomesAndUsesDedicatedPool() {
        NotificationJobService service = createService(4);

        List<ClaimedNotificationJob> batch = List.of(
                new ClaimedNotificationJob(1L, "tok-ok", "구독1", 0),
                new ClaimedNotificationJob(2L, "tok-unreg", "구독2", 0),
                new ClaimedNotificationJob(3L, "tok-invalid", "구독3", 0),
                new ClaimedNotificationJob(4L, "tok-transient", "구독4", 0),
                new ClaimedNotificationJob(5L, "tok-exhausted", "구독5", 2)
        );

        when(stateService.claimPendingBatch(eq(FIXED_NOW), anyInt()))
                .thenReturn(batch)
                .thenReturn(List.of());

        Set<String> callbackThreads = ConcurrentHashMap.newKeySet();
        when(fcmSender.sendAllAsync(anyList())).thenAnswer(inv ->
                CompletableFuture.supplyAsync(() -> List.of(
                        new FcmMessageResult(true, null),
                        new FcmMessageResult(false, "UNREGISTERED"),
                        new FcmMessageResult(false, "INVALID_ARGUMENT"),
                        new FcmMessageResult(false, "UNAVAILABLE"),
                        new FcmMessageResult(false, "INTERNAL")
                ), fcmThreadPool)
        );

        // 캡처용: recordBatchOutcome이 어느 스레드에서 호출되는지 기록
        org.mockito.Mockito.doAnswer(inv -> {
            callbackThreads.add(Thread.currentThread().getName());
            return null;
        }).when(stateService).recordBatchOutcome(anyList(), anyList(), anyList(), anyList(), any(), any());

        NotificationDispatchSummary summary = service.sendNotificationJob(FIXED_NOW);

        assertThat(summary.batchCount()).isEqualTo(1);
        assertThat(summary.totalDispatched()).isEqualTo(5);
        assertThat(summary.successCount()).isEqualTo(1);
        assertThat(summary.invalidTokenCount()).isEqualTo(2);
        assertThat(summary.retriedCount()).isEqualTo(1);
        assertThat(summary.failedCount()).isEqualTo(1);

        // 전용 fcmThreadPool 스레드에서만 콜백이 실행됐는지 검증 (ForkJoinPool.commonPool 사용 금지)
        assertThat(callbackThreads).isNotEmpty();
        assertThat(callbackThreads).allMatch(name -> name.startsWith("FCM-Async-"));

        verify(stateService).recordBatchOutcome(
                eq(List.of(1L)),
                eq(List.of(2L, 3L)),
                eq(List.of(4L)),
                eq(List.of(5L)),
                eq(FIXED_NOW),
                eq(FIXED_NOW.plusMinutes(1))
        );

        // 무효 토큰은 ClearNotificationTokenService(REQUIRES_NEW)로만 정리되고, 중복 deleteByTokenIn 호출은 제거됨
        @SuppressWarnings("unchecked")
        ArgumentCaptor<List<String>> tokenCaptor = ArgumentCaptor.forClass(List.class);
        verify(clearTokenService).invalidToken(tokenCaptor.capture());
        assertThat(tokenCaptor.getValue()).containsExactlyInAnyOrder("tok-unreg", "tok-invalid");
        verify(userNotificationRepository, never()).deleteByTokenIn(anyList());
    }

    @Test
    @DisplayName("Semaphore 배압 제어가 동시 진행 중인 배치 수를 maxInFlightBatches 이하로 제한한다")
    void sendNotificationJob_enforcesMaxInFlightBackpressure() {
        int maxInFlight = 2;
        int totalBatches = 6;
        NotificationJobService service = createService(maxInFlight);

        AtomicInteger remaining = new AtomicInteger(totalBatches);
        when(stateService.claimPendingBatch(eq(FIXED_NOW), anyInt())).thenAnswer(inv -> {
            int idx = remaining.getAndDecrement();
            if (idx <= 0) {
                return List.of();
            }
            return List.of(new ClaimedNotificationJob((long) idx, "tok-" + idx, "구독", 0));
        });

        AtomicInteger activeCount = new AtomicInteger();
        AtomicInteger maxObservedActive = new AtomicInteger();

        when(fcmSender.sendAllAsync(anyList())).thenAnswer(inv ->
                CompletableFuture.supplyAsync(() -> {
                    int current = activeCount.incrementAndGet();
                    maxObservedActive.accumulateAndGet(current, Math::max);
                    try {
                        Thread.sleep(60);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    } finally {
                        activeCount.decrementAndGet();
                    }
                    return List.of(new FcmMessageResult(true, null));
                }, fcmThreadPool)
        );

        NotificationDispatchSummary summary = service.sendNotificationJob(FIXED_NOW);

        assertThat(summary.batchCount()).isEqualTo(totalBatches);
        assertThat(summary.successCount()).isEqualTo(totalBatches);
        assertThat(maxObservedActive.get()).isLessThanOrEqualTo(maxInFlight);
    }

    @Test
    @DisplayName("FCM 비동기 호출 예외 시 배치 작업이 PROCESSING에 방치되지 않고 재시도/실패 상태로 복구된다")
    void sendNotificationJob_recoversJobsOnAsyncException() {
        NotificationJobService service = createService(2);

        List<ClaimedNotificationJob> batch = List.of(
                new ClaimedNotificationJob(10L, "tok-10", "구독10", 0),
                new ClaimedNotificationJob(11L, "tok-11", "구독11", 2)
        );
        when(stateService.claimPendingBatch(eq(FIXED_NOW), anyInt()))
                .thenReturn(batch)
                .thenReturn(List.of());

        when(fcmSender.sendAllAsync(anyList()))
                .thenReturn(CompletableFuture.failedFuture(new RuntimeException("FCM 503 Unavailable")));

        NotificationDispatchSummary summary = service.sendNotificationJob(FIXED_NOW);

        assertThat(summary.retriedCount()).isEqualTo(1);
        assertThat(summary.failedCount()).isEqualTo(1);

        verify(stateService).recordBatchOutcome(
                eq(List.of()),
                eq(List.of()),
                eq(List.of(10L)),
                eq(List.of(11L)),
                eq(FIXED_NOW),
                eq(FIXED_NOW.plusMinutes(1))
        );
    }

    @Test
    @DisplayName("무효 토큰 정리 실패가 발생해도 배치 상태 저장과 전체 발송 완료는 정상 유지된다")
    void sendNotificationJob_isolatesInvalidTokenCleanupFailure() {
        NotificationJobService service = createService(2);

        List<ClaimedNotificationJob> batch = List.of(
                new ClaimedNotificationJob(20L, "tok-bad", "구독20", 0)
        );
        when(stateService.claimPendingBatch(eq(FIXED_NOW), anyInt()))
                .thenReturn(batch)
                .thenReturn(List.of());

        when(fcmSender.sendAllAsync(anyList()))
                .thenReturn(CompletableFuture.completedFuture(List.of(new FcmMessageResult(false, "UNREGISTERED"))));
        doThrow(new RuntimeException("DB token delete error")).when(clearTokenService).invalidToken(anyList());

        NotificationDispatchSummary summary = service.sendNotificationJob(FIXED_NOW);

        assertThat(summary.invalidTokenCount()).isEqualTo(1);
        verify(stateService).recordBatchOutcome(
                eq(List.of()),
                eq(List.of(20L)),
                eq(List.of()),
                eq(List.of()),
                eq(FIXED_NOW),
                eq(FIXED_NOW.plusMinutes(1))
        );
    }
}
