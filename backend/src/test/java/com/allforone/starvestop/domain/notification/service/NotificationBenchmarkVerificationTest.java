package com.allforone.starvestop.domain.notification.service;

import com.allforone.starvestop.common.config.AsyncConfig;
import com.allforone.starvestop.common.config.PersistenceConfig;
import com.allforone.starvestop.common.config.QueryDslConfig;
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
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.autoconfigure.domain.EntityScan;
import org.springframework.boot.test.autoconfigure.jdbc.AutoConfigureTestDatabase;
import org.springframework.boot.test.autoconfigure.orm.jpa.DataJpaTest;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.context.annotation.Primary;
import org.springframework.data.jpa.repository.config.EnableJpaRepositories;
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
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 수정된 최신 알림 비동기 파이프라인의 동기(syncTest) vs 비동기(sendNotificationJob) 로컬 비교 벤치마크.
 * 환경: H2(MODE=MySQL) + HikariCP(pool=10) + DummyFcmSender(700±100ms) + fcmThreadPool(32) + Semaphore(20)
 * 실행: ./gradlew test -PincludeBenchmark=true --tests "*NotificationBenchmarkVerificationTest"
 */
@Tag("benchmark")
@DataJpaTest
@ActiveProfiles("test")
@ContextConfiguration(classes = NotificationBenchmarkVerificationTest.TestConfig.class)
@AutoConfigureTestDatabase(replace = AutoConfigureTestDatabase.Replace.NONE)
@TestPropertySource(properties = {
        "spring.datasource.url=jdbc:h2:mem:notification_bench_test;MODE=MySQL;DATABASE_TO_LOWER=TRUE;DB_CLOSE_DELAY=-1",
        "spring.datasource.driver-class-name=org.h2.Driver",
        "spring.datasource.username=sa",
        "spring.datasource.password=",
        "spring.datasource.hikari.maximum-pool-size=10",
        "spring.jpa.hibernate.ddl-auto=create-drop",
        "spring.jpa.show-sql=false",
        "spring.config.import=",
        "fcm.async.pool-size=32",
        "fcm.async.queue-capacity=160",
        "fcm.async.max-in-flight=20"
})
@Transactional(propagation = Propagation.NOT_SUPPORTED)
class NotificationBenchmarkVerificationTest {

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
    }

    @Autowired
    private NotificationJobService notificationJobService;

    @Autowired
    private NotificationJobRepository notificationJobRepository;

    @Autowired
    private NotificationJobJdbcRepository notificationJobJdbcRepository;

    @Autowired
    private DataSource dataSource;

    @MockitoBean
    private SubscriptionTimeRepository subscriptionTimeRepository;

    @BeforeEach
    void setUp() {
        notificationJobRepository.deleteAll();
    }

    @Test
    @DisplayName("20,000건(40배치) Mock FCM(700±100ms) 동기 vs 비동기(fcmThreadPool=32, Semaphore=20, HikariCP=10) 실측 비교")
    void benchmarkSyncVsAsync_20kJobs() {
        int totalJobs = 20_000;

        // 1. Sync 측정
        seedJobs(totalJobs, "sync");
        PoolStats syncPool = samplePool(() -> notificationJobService.syncTest(FIXED_NOW));
        assertAllTerminal(totalJobs);

        notificationJobRepository.deleteAll();

        // 2. Async 측정
        seedJobs(totalJobs, "async");
        PoolStats asyncPool = samplePool(() -> notificationJobService.sendNotificationJob(FIXED_NOW));
        assertAllTerminal(totalJobs);

        double speedup = (double) syncPool.summary.elapsedMs() / Math.max(1L, asyncPool.summary.elapsedMs());

        System.out.printf(
                "[BENCHMARK 20k] SYNC : elapsed=%dms, batches=%d, success=%d, invalid=%d, peakActiveConn=%d, peakAwaiting=%d%n",
                syncPool.summary.elapsedMs(), syncPool.summary.batchCount(), syncPool.summary.successCount(),
                syncPool.summary.invalidTokenCount(), syncPool.peakActive, syncPool.peakAwaiting
        );
        System.out.printf(
                "[BENCHMARK 20k] ASYNC: elapsed=%dms, batches=%d, success=%d, invalid=%d, peakActiveConn=%d, peakAwaiting=%d, speedup=%.2fx%n",
                asyncPool.summary.elapsedMs(), asyncPool.summary.batchCount(), asyncPool.summary.successCount(),
                asyncPool.summary.invalidTokenCount(), asyncPool.peakActive, asyncPool.peakAwaiting, speedup
        );

        assertThat(asyncPool.summary.batchCount()).isEqualTo(40);
        assertThat(asyncPool.summary.totalDispatched()).isEqualTo(totalJobs);
        assertThat(asyncPool.summary.retriedCount()).isZero();
        assertThat(asyncPool.summary.failedCount()).isZero();
        assertThat(asyncPool.summary.elapsedMs()).isLessThan(syncPool.summary.elapsedMs() / 5);
    }

    private void seedJobs(int totalJobs, String prefix) {
        List<NotificationJob> jobs = new ArrayList<>(totalJobs);
        for (int i = 0; i < totalJobs; i++) {
            jobs.add(new NotificationJob((long) i, prefix + "-tok-" + i, "벤치구독", FIXED_NOW));
        }
        notificationJobJdbcRepository.bulkInsertIgnore(jobs);
    }

    private void assertAllTerminal(int expectedTotal) {
        List<NotificationJob> all = notificationJobRepository.findAll();
        assertThat(all).hasSize(expectedTotal);
        long nonTerminal = all.stream()
                .filter(j -> j.getStatus() == JobStatus.PENDING || j.getStatus() == JobStatus.PROCESSING)
                .count();
        assertThat(nonTerminal).isZero();
    }

    private PoolStats samplePool(java.util.function.Supplier<NotificationDispatchSummary> action) {
        HikariPoolMXBean poolBean = ((HikariDataSource) dataSource).getHikariPoolMXBean();
        AtomicInteger peakActive = new AtomicInteger();
        AtomicInteger peakAwaiting = new AtomicInteger();
        ScheduledExecutorService sampler = Executors.newSingleThreadScheduledExecutor();
        sampler.scheduleAtFixedRate(() -> {
            if (poolBean != null) {
                peakActive.accumulateAndGet(poolBean.getActiveConnections(), Math::max);
                peakAwaiting.accumulateAndGet(poolBean.getThreadsAwaitingConnection(), Math::max);
            }
        }, 0, 20, TimeUnit.MILLISECONDS);
        try {
            NotificationDispatchSummary summary = action.get();
            return new PoolStats(summary, peakActive.get(), peakAwaiting.get());
        } finally {
            sampler.shutdownNow();
        }
    }

    private record PoolStats(NotificationDispatchSummary summary, int peakActive, int peakAwaiting) {
    }
}
