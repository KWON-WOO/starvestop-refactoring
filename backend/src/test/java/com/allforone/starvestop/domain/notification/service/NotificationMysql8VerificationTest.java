package com.allforone.starvestop.domain.notification.service;

import com.allforone.starvestop.common.config.AsyncConfig;
import com.allforone.starvestop.common.config.PersistenceConfig;
import com.allforone.starvestop.common.config.QueryDslConfig;
import com.allforone.starvestop.domain.notification.dto.ClaimedNotificationJob;
import com.allforone.starvestop.domain.notification.dto.NotificationDispatchSummary;
import com.allforone.starvestop.domain.notification.dto.ZombieRecoveryResult;
import com.allforone.starvestop.domain.notification.entity.NotificationJob;
import com.allforone.starvestop.domain.notification.entity.UserNotification;
import com.allforone.starvestop.domain.notification.enums.JobStatus;
import com.allforone.starvestop.domain.notification.repository.NotificationJobJdbcRepository;
import com.allforone.starvestop.domain.notification.repository.NotificationJobRepository;
import com.allforone.starvestop.domain.notification.repository.UserNotificationRepository;
import com.allforone.starvestop.domain.subscription.repository.SubscriptionTimeRepository;
import com.zaxxer.hikari.HikariDataSource;
import com.zaxxer.hikari.HikariPoolMXBean;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.config.BeanPostProcessor;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.autoconfigure.domain.EntityScan;
import org.springframework.boot.test.autoconfigure.jdbc.AutoConfigureTestDatabase;
import org.springframework.boot.test.autoconfigure.orm.jpa.DataJpaTest;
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
import java.sql.Timestamp;
import java.time.Clock;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 실제 MySQL 8.0 InnoDB 컨테이너 대상 알림 비동기 파이프라인 종합 검증 및 20만 건 실측 벤치마크.
 * 실행: ./gradlew test -PincludeMysqlVerify=true --tests "*NotificationMysql8VerificationTest"
 */
@Tag("mysql-verify")
@DataJpaTest
@ActiveProfiles("test")
@ContextConfiguration(classes = NotificationMysql8VerificationTest.TestConfig.class)
@AutoConfigureTestDatabase(replace = AutoConfigureTestDatabase.Replace.NONE)
@TestPropertySource(properties = {
        "spring.datasource.url=jdbc:mysql://localhost:13306/starvestop_verify?useSSL=false&allowPublicKeyRetrieval=true&serverTimezone=Asia/Seoul&rewriteBatchedStatements=true",
        "spring.datasource.driver-class-name=com.mysql.cj.jdbc.Driver",
        "spring.datasource.username=root",
        "spring.datasource.password=verifypass",
        "spring.datasource.hikari.maximum-pool-size=10",
        "spring.datasource.hikari.pool-name=mysql8-verify-pool",
        "spring.jpa.hibernate.ddl-auto=create-drop",
        "spring.jpa.show-sql=false",
        "spring.config.import=",
        "fcm.async.pool-size=32",
        "fcm.async.queue-capacity=160",
        "fcm.async.max-in-flight=20"
})
@Transactional(propagation = Propagation.NOT_SUPPORTED)
class NotificationMysql8VerificationTest {

    private static final ZoneId KST = ZoneId.of("Asia/Seoul");
    private static final LocalDateTime FIXED_NOW = LocalDateTime.of(2026, 5, 1, 12, 0, 0);

    @SpringBootApplication
    @EntityScan(basePackageClasses = {NotificationJob.class, UserNotification.class})
    @EnableJpaRepositories(basePackageClasses = {NotificationJobRepository.class, UserNotificationRepository.class})
    @Import({
            PersistenceConfig.class,
            QueryDslConfig.class,
            AsyncConfig.class,
            DummyFcmSender.class,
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

        @Bean
        SimpleMeterRegistry meterRegistry() {
            return new SimpleMeterRegistry();
        }

        @Bean
        static BeanPostProcessor hikariMetricsBinder(SimpleMeterRegistry meterRegistry) {
            return new BeanPostProcessor() {
                @Override
                public Object postProcessBeforeInitialization(Object bean, String beanName) {
                    if (bean instanceof HikariDataSource hikari) {
                        hikari.setMetricRegistry(meterRegistry);
                    }
                    return bean;
                }
            };
        }
    }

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
    private SimpleMeterRegistry meterRegistry;

    @MockitoBean
    private SubscriptionTimeRepository subscriptionTimeRepository;

    @BeforeEach
    void setUp() {
        jdbcTemplate.execute("TRUNCATE TABLE notification_jobs");
        jdbcTemplate.execute("TRUNCATE TABLE user_notifications");
    }

    @Test
    @DisplayName("MySQL 8.0 InnoDB: EXPLAIN 인덱스 사용(COALESCE 비교 포함), 4스레드 SKIP LOCKED 동시 선점, 좀비 복구 회귀 검증")
    void verifyMysql8ExplainConcurrencyAndZombieRecovery() throws Exception {
        // 1. 10,000건 시딩 + 다양한 상태 분포로 통계 갱신
        int seedCount = 10_000;
        seedJobs(seedCount, "exp");
        // 일부를 PROCESSING(최근/오래됨)과 SUCCESS로 분산해 옵티마이저가 현실적인 분포를 보게 함
        jdbcTemplate.update(
                "UPDATE notification_jobs SET status = 'SUCCESS', updated_at = ? WHERE id <= 7000",
                Timestamp.valueOf(FIXED_NOW)
        );
        jdbcTemplate.update(
                "UPDATE notification_jobs SET status = 'PROCESSING', processing_started_at = ?, updated_at = ? WHERE id BETWEEN 7001 AND 7900",
                Timestamp.valueOf(FIXED_NOW.minusMinutes(2)), Timestamp.valueOf(FIXED_NOW.minusMinutes(2))
        );
        jdbcTemplate.update(
                "UPDATE notification_jobs SET status = 'PROCESSING', processing_started_at = ?, updated_at = ? WHERE id BETWEEN 7901 AND 8000",
                Timestamp.valueOf(FIXED_NOW.minusMinutes(15)), Timestamp.valueOf(FIXED_NOW.minusMinutes(15))
        );
        jdbcTemplate.execute("ANALYZE TABLE notification_jobs");

        // 1-A. 선점 쿼리 EXPLAIN (개선 전: ORDER BY id ASC vs 개선 후: ORDER BY target_datetime ASC, id ASC)
        List<Map<String, Object>> claimExplainBefore = jdbcTemplate.queryForList(
                """
                EXPLAIN SELECT id FROM notification_jobs
                WHERE status = 'PENDING'
                  AND target_datetime <= ?
                  AND (next_retry_at IS NULL OR next_retry_at <= ?)
                ORDER BY id ASC
                LIMIT 500
                FOR UPDATE SKIP LOCKED
                """,
                Timestamp.valueOf(FIXED_NOW), Timestamp.valueOf(FIXED_NOW)
        );
        List<Map<String, Object>> claimExplainAfter = jdbcTemplate.queryForList(
                """
                EXPLAIN SELECT id FROM notification_jobs
                WHERE status = 'PENDING'
                  AND target_datetime <= ?
                  AND (next_retry_at IS NULL OR next_retry_at <= ?)
                ORDER BY target_datetime ASC, id ASC
                LIMIT 500
                FOR UPDATE SKIP LOCKED
                """,
                Timestamp.valueOf(FIXED_NOW), Timestamp.valueOf(FIXED_NOW)
        );
        System.out.println("[MYSQL8 EXPLAIN CLAIM BEFORE] " + claimExplainBefore);
        System.out.println("[MYSQL8 EXPLAIN CLAIM AFTER ] " + claimExplainAfter);
        assertThat(String.valueOf(claimExplainAfter.get(0).get("key"))).isEqualToIgnoringCase("idx_job_status_target_id");
        assertThat(String.valueOf(claimExplainAfter.get(0).get("type"))).isEqualToIgnoringCase("range");
        assertThat(String.valueOf(claimExplainAfter.get(0).get("Extra"))).doesNotContainIgnoringCase("filesort");

        // 1-B. 좀비 복구 쿼리 EXPLAIN (개선 후: 함수 없이 직접 비교 vs 개선 전: COALESCE)
        List<Map<String, Object>> zombieExplainFixed = jdbcTemplate.queryForList(
                """
                EXPLAIN SELECT id FROM notification_jobs
                WHERE status = 'PROCESSING'
                  AND processing_started_at <= ?
                """,
                Timestamp.valueOf(FIXED_NOW.minusMinutes(10))
        );
        List<Map<String, Object>> zombieExplainCoalesce = jdbcTemplate.queryForList(
                """
                EXPLAIN SELECT id FROM notification_jobs
                WHERE status = 'PROCESSING'
                  AND COALESCE(processing_started_at, updated_at) <= ?
                """,
                Timestamp.valueOf(FIXED_NOW.minusMinutes(10))
        );
        System.out.println("[MYSQL8 EXPLAIN ZOMBIE FIXED   ] " + zombieExplainFixed);
        System.out.println("[MYSQL8 EXPLAIN ZOMBIE COALESCE] " + zombieExplainCoalesce);

        assertThat(String.valueOf(zombieExplainFixed.get(0).get("key")))
                .isEqualToIgnoringCase("idx_job_status_processing_started");
        assertThat(String.valueOf(zombieExplainFixed.get(0).get("type")))
                .isEqualToIgnoringCase("range");

        // 2. 좀비 복구 검증 (7001~7900 최근 2분 전은 유지, 7901~8000 15분 전 100건만 복구)
        ZombieRecoveryResult zombieResult = stateService.recoverZombieJobs(FIXED_NOW, 10, 3);
        System.out.println("[MYSQL8 ZOMBIE RECOVERY] " + zombieResult);
        assertThat(zombieResult.requeuedCount()).isEqualTo(100);
        assertThat(zombieResult.failedCount()).isZero();

        // 3. 4스레드 동시 SKIP LOCKED 선점 (남은 PENDING: 8001~10000 2,000건 + 복구 100건 = 2,100건)
        int expectedClaimable = 2_100;
        int workers = 4;
        ExecutorService pool = Executors.newFixedThreadPool(workers);
        CountDownLatch ready = new CountDownLatch(workers);
        CountDownLatch start = new CountDownLatch(1);
        Set<Long> claimedIds = ConcurrentHashMap.newKeySet();
        AtomicInteger duplicates = new AtomicInteger();

        try {
            List<Future<?>> futures = new ArrayList<>();
            for (int w = 0; w < workers; w++) {
                futures.add(pool.submit(() -> {
                    ready.countDown();
                    try {
                        start.await();
                        while (true) {
                            List<ClaimedNotificationJob> batch = stateService.claimPendingBatch(FIXED_NOW, 100);
                            if (batch.isEmpty()) {
                                break;
                            }
                            for (ClaimedNotificationJob job : batch) {
                                if (!claimedIds.add(job.id())) {
                                    duplicates.incrementAndGet();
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
            pool.shutdownNow();
        }

        System.out.printf("[MYSQL8 SKIP LOCKED] workers=%d, claimed=%d, duplicates=%d%n",
                workers, claimedIds.size(), duplicates.get());
        assertThat(duplicates.get()).isZero();
        assertThat(claimedIds).hasSize(expectedClaimable);
    }

    @Test
    @DisplayName("MySQL 8.0 InnoDB: 200,000건(400배치) 동기 1회 vs 비동기 3회 반복 실측 벤치마크")
    void benchmarkMysql8_200kSyncVsAsync() {
        int totalJobs = 200_000;

        // 1. Sync 1회
        long syncSeedMs = seedJobs(totalJobs, "sync");
        jdbcTemplate.execute("ANALYZE TABLE notification_jobs");
        BenchRun syncRun = measureRun("SYNC-1", () -> notificationJobService.syncTest(FIXED_NOW));
        assertAllTerminal(totalJobs);
        System.out.printf("[MYSQL8 200K] seed=%dms | %s%n", syncSeedMs, syncRun.format());

        // 2. Async 3회 반복
        List<BenchRun> asyncRuns = new ArrayList<>();
        for (int run = 1; run <= 3; run++) {
            jdbcTemplate.execute("TRUNCATE TABLE notification_jobs");
            long asyncSeedMs = seedJobs(totalJobs, "async" + run);
            jdbcTemplate.execute("ANALYZE TABLE notification_jobs");
            BenchRun asyncRun = measureRun("ASYNC-" + run, () -> notificationJobService.sendNotificationJob(FIXED_NOW));
            assertAllTerminal(totalJobs);
            asyncRuns.add(asyncRun);
            double speedup = (double) syncRun.summary.elapsedMs() / Math.max(1L, asyncRun.summary.elapsedMs());
            System.out.printf("[MYSQL8 200K] seed=%dms | %s | speedup=%.2fx%n",
                    asyncSeedMs, asyncRun.format(), speedup);
        }

        double avgAsyncMs = asyncRuns.stream().mapToLong(r -> r.summary.elapsedMs()).average().orElse(0);
        double avgSpeedup = syncRun.summary.elapsedMs() / Math.max(1.0, avgAsyncMs);
        System.out.printf(
                "[MYSQL8 200K SUMMARY] sync=%dms (%.2fs) vs asyncAvg=%.0fms (%.2fs), avgSpeedup=%.2fx%n",
                syncRun.summary.elapsedMs(), syncRun.summary.elapsedMs() / 1000.0,
                avgAsyncMs, avgAsyncMs / 1000.0, avgSpeedup
        );

        assertThat(syncRun.summary.totalDispatched()).isEqualTo(totalJobs);
        for (BenchRun r : asyncRuns) {
            assertThat(r.summary.batchCount()).isEqualTo(400);
            assertThat(r.summary.totalDispatched()).isEqualTo(totalJobs);
            assertThat(r.summary.retriedCount()).isZero();
            assertThat(r.summary.failedCount()).isZero();
            assertThat(r.summary.elapsedMs()).isLessThan(syncRun.summary.elapsedMs() / 8);
        }
    }

    private long seedJobs(int totalJobs, String prefix) {
        long t0 = System.currentTimeMillis();
        int chunkSize = 10_000;
        for (int offset = 0; offset < totalJobs; offset += chunkSize) {
            int end = Math.min(offset + chunkSize, totalJobs);
            List<NotificationJob> chunk = new ArrayList<>(end - offset);
            for (int i = offset; i < end; i++) {
                chunk.add(new NotificationJob((long) i, prefix + "-tok-" + i, "정기구독", FIXED_NOW));
            }
            notificationJobJdbcRepository.bulkInsertIgnore(chunk);
        }
        return System.currentTimeMillis() - t0;
    }

    private void assertAllTerminal(int expectedTotal) {
        Integer total = jdbcTemplate.queryForObject("SELECT COUNT(*) FROM notification_jobs", Integer.class);
        Integer nonTerminal = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM notification_jobs WHERE status IN ('PENDING', 'PROCESSING')",
                Integer.class
        );
        assertThat(total).isEqualTo(expectedTotal);
        assertThat(nonTerminal).isZero();
    }

    private BenchRun measureRun(String label, java.util.function.Supplier<NotificationDispatchSummary> action) {
        HikariPoolMXBean poolBean = ((HikariDataSource) dataSource).getHikariPoolMXBean();
        AtomicInteger peakActive = new AtomicInteger();
        AtomicInteger peakAwaiting = new AtomicInteger();

        long usageCountBefore = timerCount("hikaricp.connections.usage");
        double usageTotalBefore = timerTotalMs("hikaricp.connections.usage");
        long acquireCountBefore = timerCount("hikaricp.connections.acquire");
        double acquireTotalBefore = timerTotalMs("hikaricp.connections.acquire");

        ScheduledExecutorService sampler = Executors.newSingleThreadScheduledExecutor();
        sampler.scheduleAtFixedRate(() -> {
            if (poolBean != null) {
                peakActive.accumulateAndGet(poolBean.getActiveConnections(), Math::max);
                peakAwaiting.accumulateAndGet(poolBean.getThreadsAwaitingConnection(), Math::max);
            }
        }, 0, 20, TimeUnit.MILLISECONDS);

        try {
            NotificationDispatchSummary summary = action.get();
            long usageCountDelta = Math.max(1L, timerCount("hikaricp.connections.usage") - usageCountBefore);
            double usageAvgMs = (timerTotalMs("hikaricp.connections.usage") - usageTotalBefore) / usageCountDelta;
            double usageMaxMs = timerMaxMs("hikaricp.connections.usage");

            long acquireCountDelta = Math.max(1L, timerCount("hikaricp.connections.acquire") - acquireCountBefore);
            double acquireAvgMs = (timerTotalMs("hikaricp.connections.acquire") - acquireTotalBefore) / acquireCountDelta;
            double acquireMaxMs = timerMaxMs("hikaricp.connections.acquire");

            return new BenchRun(
                    label, summary, peakActive.get(), peakAwaiting.get(),
                    usageAvgMs, usageMaxMs, acquireAvgMs, acquireMaxMs
            );
        } finally {
            sampler.shutdownNow();
        }
    }

    private long timerCount(String name) {
        Timer t = meterRegistry.find(name).timer();
        return t == null ? 0L : t.count();
    }

    private double timerTotalMs(String name) {
        Timer t = meterRegistry.find(name).timer();
        return t == null ? 0.0 : t.totalTime(TimeUnit.MILLISECONDS);
    }

    private double timerMaxMs(String name) {
        Timer t = meterRegistry.find(name).timer();
        return t == null ? 0.0 : t.max(TimeUnit.MILLISECONDS);
    }

    private record BenchRun(
            String label,
            NotificationDispatchSummary summary,
            int peakActive,
            int peakAwaiting,
            double usageAvgMs,
            double usageMaxMs,
            double acquireAvgMs,
            double acquireMaxMs
    ) {
        String format() {
            double tps = summary.totalDispatched() * 1000.0 / Math.max(1L, summary.elapsedMs());
            return String.format(
                    "%s: elapsed=%dms (%.2fs), throughput=%.0f/s, batches=%d, ok=%d, invalid=%d, peakActive=%d, peakWait=%d, connUsageAvg=%.2fms, connUsageMax=%.2fms, acquireAvg=%.2fms, acquireMax=%.2fms",
                    label, summary.elapsedMs(), summary.elapsedMs() / 1000.0, tps,
                    summary.batchCount(), summary.successCount(), summary.invalidTokenCount(),
                    peakActive, peakAwaiting, usageAvgMs, usageMaxMs, acquireAvgMs, acquireMaxMs
            );
        }
    }
}
