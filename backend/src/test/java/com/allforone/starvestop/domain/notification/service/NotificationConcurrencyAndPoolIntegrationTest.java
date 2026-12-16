package com.allforone.starvestop.domain.notification.service;

import com.allforone.starvestop.common.config.AsyncConfig;
import com.allforone.starvestop.common.config.PersistenceConfig;
import com.allforone.starvestop.common.config.QueryDslConfig;
import com.allforone.starvestop.domain.notification.controller.NotificationTestController;
import com.allforone.starvestop.domain.notification.dto.ClaimedNotificationJob;
import com.allforone.starvestop.domain.notification.dto.FcmMessageResult;
import com.allforone.starvestop.domain.notification.dto.NotificationDispatchSummary;
import com.allforone.starvestop.domain.notification.entity.NotificationJob;
import com.allforone.starvestop.domain.notification.entity.UserNotification;
import com.allforone.starvestop.domain.notification.enums.JobStatus;
import com.allforone.starvestop.domain.notification.repository.NotificationJobJdbcRepository;
import com.allforone.starvestop.domain.notification.repository.NotificationJobRepository;
import com.allforone.starvestop.domain.notification.repository.UserNotificationRepository;
import com.allforone.starvestop.domain.subscription.repository.SubscriptionTimeRepository;
import com.zaxxer.hikari.HikariDataSource;
import com.zaxxer.hikari.HikariPoolMXBean;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.autoconfigure.domain.EntityScan;
import org.springframework.boot.test.autoconfigure.jdbc.AutoConfigureTestDatabase;
import org.springframework.boot.test.autoconfigure.orm.jpa.DataJpaTest;
import org.springframework.context.ApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.context.annotation.Primary;
import org.springframework.data.jpa.repository.config.EnableJpaRepositories;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.ContextConfiguration;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import javax.sql.DataSource;
import java.time.Clock;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.when;

@DataJpaTest
@ActiveProfiles("test")
@ContextConfiguration(classes = NotificationConcurrencyAndPoolIntegrationTest.TestConfig.class)
@AutoConfigureTestDatabase(replace = AutoConfigureTestDatabase.Replace.NONE)
@TestPropertySource(properties = {
        "spring.datasource.url=jdbc:h2:mem:notification_pool_test;MODE=MySQL;DATABASE_TO_LOWER=TRUE;DB_CLOSE_DELAY=-1",
        "spring.datasource.driver-class-name=org.h2.Driver",
        "spring.datasource.username=sa",
        "spring.datasource.password=",
        "spring.datasource.hikari.maximum-pool-size=2",
        "spring.datasource.hikari.connection-timeout=3000",
        "spring.jpa.hibernate.ddl-auto=create-drop",
        "spring.jpa.show-sql=false",
        "spring.config.import=",
        "fcm.async.pool-size=16",
        "fcm.async.queue-capacity=64",
        "fcm.async.max-in-flight=10"
})
@Transactional(propagation = Propagation.NOT_SUPPORTED)
class NotificationConcurrencyAndPoolIntegrationTest {

    private static final ZoneId KST = ZoneId.of("Asia/Seoul");
    private static final LocalDateTime FIXED_NOW = LocalDateTime.of(2026, 5, 1, 12, 0, 0);

    @SpringBootApplication
    @EntityScan(basePackageClasses = {NotificationJob.class, UserNotification.class})
    @EnableJpaRepositories(basePackageClasses = {NotificationJobRepository.class, UserNotificationRepository.class})
    @Import({
            PersistenceConfig.class,
            QueryDslConfig.class,
            AsyncConfig.class,
            NotificationJobStateService.class,
            NotificationJobJdbcRepository.class,
            ClearNotificationTokenService.class,
            NotificationJobService.class
    })
    static class TestConfig {
        @Bean
        @Primary
        Clock fixedTestClock() {
            return Clock.fixed(FIXED_NOW.atZone(KST).toInstant(), KST);
        }
    }

    @Autowired
    private ApplicationContext applicationContext;

    @Autowired
    private NotificationJobService notificationJobService;

    @Autowired
    private NotificationJobStateService stateService;

    @Autowired
    private NotificationJobRepository notificationJobRepository;

    @Autowired
    private NotificationJobJdbcRepository notificationJobJdbcRepository;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Autowired
    private DataSource dataSource;

    @Autowired
    @Qualifier("fcmThreadPool")
    private Executor fcmThreadPool;

    @MockitoBean
    private SubscriptionTimeRepository subscriptionTimeRepository;

    @MockitoBean
    private FcmSender fcmSender;

    @BeforeEach
    void setUp() {
        notificationJobRepository.deleteAll();
    }

    @Test
    @DisplayName("다중 워커(4스레드) 동시 선점 시 중복 선점 0건·누락 0건으로 1,000건이 모두 PROCESSING 전이된다")
    void concurrentClaimPendingBatch_noDuplicatesAndNoLoss() throws Exception {
        int totalJobs = 1000;
        List<NotificationJob> jobs = new ArrayList<>(totalJobs);
        for (int i = 0; i < totalJobs; i++) {
            jobs.add(new NotificationJob((long) i, "tok-conc-" + i, "동시성구독", FIXED_NOW));
        }
        notificationJobJdbcRepository.bulkInsertIgnore(jobs);

        int workers = 4;
        ExecutorService workerPool = Executors.newFixedThreadPool(workers);
        CountDownLatch ready = new CountDownLatch(workers);
        CountDownLatch start = new CountDownLatch(1);
        Set<Long> claimedIds = ConcurrentHashMap.newKeySet();
        AtomicInteger duplicateCount = new AtomicInteger();

        try {
            List<Future<?>> futures = new ArrayList<>();
            for (int w = 0; w < workers; w++) {
                futures.add(workerPool.submit(() -> {
                    ready.countDown();
                    try {
                        start.await();
                        while (true) {
                            List<ClaimedNotificationJob> batch = stateService.claimPendingBatch(FIXED_NOW, 50);
                            if (batch.isEmpty()) {
                                break;
                            }
                            for (ClaimedNotificationJob item : batch) {
                                if (!claimedIds.add(item.id())) {
                                    duplicateCount.incrementAndGet();
                                }
                            }
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }));
            }

            ready.await();
            start.countDown();
            for (Future<?> f : futures) {
                f.get();
            }
        } finally {
            workerPool.shutdownNow();
        }

        assertThat(duplicateCount.get()).isZero();
        assertThat(claimedIds).hasSize(totalJobs);

        long processingCount = notificationJobRepository.findAll().stream()
                .filter(j -> j.getStatus() == JobStatus.PROCESSING && FIXED_NOW.equals(j.getProcessingStartedAt()))
                .count();
        assertThat(processingCount).isEqualTo(totalJobs);
    }

    @Test
    @DisplayName("HikariCP 풀 크기 2개 환경에서도 트랜잭션 분리로 10개 배치(5,000건, 배치당 250ms)가 병렬 실행돼 커넥션 고갈 없이 빠르게 완료된다")
    void tinyHikariPool_parallelAsyncBatchesDoNotHoldDbConnectionsDuringFcmIo() {
        int totalJobs = 5000; // 10 batches * 500
        List<NotificationJob> jobs = new ArrayList<>(totalJobs);
        for (int i = 0; i < totalJobs; i++) {
            jobs.add(new NotificationJob((long) i, "tok-pool-" + i, "풀격리구독", FIXED_NOW));
        }
        notificationJobJdbcRepository.bulkInsertIgnore(jobs);

        AtomicInteger activeIo = new AtomicInteger();
        AtomicInteger peakParallelIo = new AtomicInteger();
        AtomicInteger maxActiveDbConnectionsDuringIo = new AtomicInteger();

        HikariPoolMXBean poolBean = ((HikariDataSource) dataSource).getHikariPoolMXBean();

        when(fcmSender.sendAllAsync(anyList())).thenAnswer(inv -> {
            List<?> messages = inv.getArgument(0);
            return CompletableFuture.supplyAsync(() -> {
                int current = activeIo.incrementAndGet();
                peakParallelIo.accumulateAndGet(current, Math::max);
                try {
                    Thread.sleep(250);
                    if (poolBean != null) {
                        maxActiveDbConnectionsDuringIo.accumulateAndGet(poolBean.getActiveConnections(), Math::max);
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                } finally {
                    activeIo.decrementAndGet();
                }
                List<FcmMessageResult> results = new ArrayList<>(messages.size());
                for (int i = 0; i < messages.size(); i++) {
                    results.add(new FcmMessageResult(true, null));
                }
                return results;
            }, fcmThreadPool);
        });

        NotificationDispatchSummary summary = notificationJobService.sendNotificationJob(FIXED_NOW);

        assertThat(summary.batchCount()).isEqualTo(10);
        assertThat(summary.successCount()).isEqualTo(totalJobs);
        assertThat(summary.failedCount()).isZero();
        assertThat(summary.retriedCount()).isZero();

        // 풀 크기가 2개뿐인데도 3개 이상의 FCM I/O 배치가 동시에 병렬 실행돼야 DB 커넥션과 분리됐음이 증명됨
        assertThat(peakParallelIo.get()).isGreaterThan(2);
        // 직렬(10 * 250ms = 2,500ms) 및 풀 크기 2개 블로킹(5 * 250ms = 1,250ms)보다 뚜렷하게 빨라야 함
        assertThat(summary.elapsedMs()).isLessThan(1200L);
        assertThat(maxActiveDbConnectionsDuringIo.get()).isLessThanOrEqualTo(2);

        long remainingPendingOrProcessing = notificationJobRepository.findAll().stream()
                .filter(j -> j.getStatus() == JobStatus.PENDING || j.getStatus() == JobStatus.PROCESSING)
                .count();
        assertThat(remainingPendingOrProcessing).isZero();
    }

    @Test
    @DisplayName("좀비 복구 인덱스와 유니크 제약이 스키마에 생성되고, test 프로파일에서는 NotificationTestController 빈이 등록되지 않는다")
    void schemaIndexesExist_andTestControllerNotLoadedOutsideLocalProfile() {
        List<String> indexNames = jdbcTemplate.queryForList(
                "SELECT INDEX_NAME FROM INFORMATION_SCHEMA.INDEXES WHERE LOWER(TABLE_NAME) = 'notification_jobs'",
                String.class
        ).stream().map(String::toLowerCase).toList();

        assertThat(indexNames).anyMatch(name -> name.contains("idx_job_status_target_id"));
        assertThat(indexNames).anyMatch(name -> name.contains("idx_job_status_processing_started"));

        String explainPlan = jdbcTemplate.queryForObject(
                "EXPLAIN SELECT id FROM notification_jobs WHERE status = 'PROCESSING' AND processing_started_at <= CURRENT_TIMESTAMP",
                String.class
        );
        assertThat(explainPlan).isNotNull();
        assertThat(explainPlan.toLowerCase()).contains("idx_job_status_processing_started");

        // @Profile("local") 컨트롤러는 test 프로파일에서 로드되지 않아야 함
        assertThat(applicationContext.getBeansOfType(NotificationTestController.class)).isEmpty();
    }
}
