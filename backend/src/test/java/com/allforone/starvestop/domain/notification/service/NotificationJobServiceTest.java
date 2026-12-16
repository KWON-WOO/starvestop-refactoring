package com.allforone.starvestop.domain.notification.service;

import com.allforone.starvestop.domain.notification.controller.NotificationTestController;
import com.allforone.starvestop.domain.notification.dto.ClaimedNotificationJob;
import com.allforone.starvestop.domain.notification.dto.FcmMessageResult;
import com.allforone.starvestop.domain.notification.dto.NotificationDispatchSummary;
import com.allforone.starvestop.domain.notification.enums.DayBit;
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
import org.springframework.context.annotation.Profile;
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;

import java.time.Clock;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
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
        return createService(maxInFlight, fixedClock, 30L);
    }

    private NotificationJobService createService(int maxInFlight, Clock clock, long batchTimeoutSeconds) {
        return new NotificationJobService(
                clearTokenService,
                userNotificationRepository,
                notificationJobJdbcRepository,
                notificationJobRepository,
                subscriptionTimeRepository,
                stateService,
                fcmSender,
                fcmThreadPool,
                clock,
                maxInFlight,
                10,
                3,
                1L,
                batchTimeoutSeconds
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

    @Test
    @DisplayName("FCM 응답이 지연되어 배치 타임아웃이 초과되면 무한 대기하지 않고 재시도 상태로 복구된다")
    void sendNotificationJob_recoversJobsOnBatchTimeout() {
        NotificationJobService service = createService(2, fixedClock, 1L);

        List<ClaimedNotificationJob> batch = List.of(
                new ClaimedNotificationJob(30L, "tok-hang", "구독30", 0)
        );
        when(stateService.claimPendingBatch(eq(FIXED_NOW), anyInt()))
                .thenReturn(batch)
                .thenReturn(List.of());

        // 응답이 오지 않는 미완료 Future
        when(fcmSender.sendAllAsync(anyList())).thenReturn(new CompletableFuture<>());

        NotificationDispatchSummary summary = service.sendNotificationJob(FIXED_NOW);

        assertThat(summary.retriedCount()).isEqualTo(1);
        verify(stateService).recordBatchOutcome(
                eq(List.of()),
                eq(List.of()),
                eq(List.of(30L)),
                eq(List.of()),
                eq(FIXED_NOW),
                eq(FIXED_NOW.plusMinutes(1))
        );
    }

    @Test
    @DisplayName("다음 배치 선점 중 DB 예외가 발생해도 이미 제출된 비동기 배치는 완료 대기 후 예외를 전파한다")
    void sendNotificationJob_awaitsInFlightBatchesWhenNextClaimFails() {
        NotificationJobService service = createService(2);

        List<ClaimedNotificationJob> firstBatch = List.of(
                new ClaimedNotificationJob(40L, "tok-40", "구독40", 0)
        );
        when(stateService.claimPendingBatch(eq(FIXED_NOW), anyInt()))
                .thenReturn(firstBatch)
                .thenThrow(new RuntimeException("DB connection lost"));

        AtomicBoolean firstBatchCompleted = new AtomicBoolean(false);
        when(fcmSender.sendAllAsync(anyList())).thenAnswer(inv ->
                CompletableFuture.supplyAsync(() -> {
                    try {
                        Thread.sleep(100);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                    firstBatchCompleted.set(true);
                    return List.of(new FcmMessageResult(true, null));
                }, fcmThreadPool)
        );

        assertThatThrownBy(() -> service.sendNotificationJob(FIXED_NOW))
                .isInstanceOf(RuntimeException.class)
                .hasMessage("DB connection lost");

        // 예외 전파 시점에 첫 배치가 이미 완료 및 상태 반영까지 끝났어야 함
        assertThat(firstBatchCompleted.get()).isTrue();
        verify(stateService).recordBatchOutcome(
                eq(List.of(40L)),
                eq(List.of()),
                eq(List.of()),
                eq(List.of()),
                eq(FIXED_NOW),
                eq(FIXED_NOW.plusMinutes(1))
        );
    }

    @Test
    @DisplayName("UTC 기준 전날 18:00(KST 새벽 03:00 토요일) 프리로드 시 시스템 타임존이 아닌 KST 토요일 비트를 조회한다")
    void preload_usesKstClockForDayBit() {
        // 2026-05-01T18:00:00Z = 2026-05-02T03:00:00+09:00 (토요일)
        Clock kstSaturdayAt3Am = Clock.fixed(Instant.parse("2026-05-01T18:00:00Z"), KST);
        NotificationJobService service = createService(2, kstSaturdayAt3Am, 30L);

        when(userNotificationRepository.findByTargetList(eq(DayBit.SATURDAY.getBit()), eq(0L), anyInt()))
                .thenReturn(List.of());

        service.preload(0L);

        verify(userNotificationRepository).findByTargetList(eq(DayBit.SATURDAY.getBit()), eq(0L), anyInt());
    }

    @Test
    @DisplayName("알림 테스트 컨트롤러는 local 프로파일에서만 활성화되도록 제한돼 있다")
    void notificationTestController_isRestrictedToLocalProfile() {
        Profile profile = NotificationTestController.class.getAnnotation(Profile.class);
        assertThat(profile).isNotNull();
        assertThat(profile.value()).containsExactly("local");
    }
}
