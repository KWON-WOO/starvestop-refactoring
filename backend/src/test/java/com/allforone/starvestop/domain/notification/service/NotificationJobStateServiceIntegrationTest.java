package com.allforone.starvestop.domain.notification.service;

import com.allforone.starvestop.common.config.PersistenceConfig;
import com.allforone.starvestop.domain.notification.dto.ClaimedNotificationJob;
import com.allforone.starvestop.domain.notification.dto.ZombieRecoveryResult;
import com.allforone.starvestop.domain.notification.entity.NotificationJob;
import com.allforone.starvestop.domain.notification.enums.JobStatus;
import com.allforone.starvestop.domain.notification.repository.NotificationJobJdbcRepository;
import com.allforone.starvestop.domain.notification.repository.NotificationJobRepository;
import com.allforone.starvestop.domain.notification.repository.UserNotificationRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.autoconfigure.domain.EntityScan;
import org.springframework.boot.test.autoconfigure.jdbc.AutoConfigureTestDatabase;
import org.springframework.boot.test.autoconfigure.orm.jpa.DataJpaTest;
import org.springframework.context.annotation.ComponentScan;
import org.springframework.context.annotation.FilterType;
import org.springframework.context.annotation.Import;
import org.springframework.data.jpa.repository.config.EnableJpaRepositories;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.ContextConfiguration;
import org.springframework.test.context.TestPropertySource;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.sql.Timestamp;
import java.time.LocalDateTime;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

@DataJpaTest
@ActiveProfiles("test")
@ContextConfiguration(classes = NotificationJobStateServiceIntegrationTest.TestConfig.class)
@AutoConfigureTestDatabase(replace = AutoConfigureTestDatabase.Replace.NONE)
@TestPropertySource(properties = {
        "spring.datasource.url=jdbc:h2:mem:notification_job_test;MODE=MySQL;DATABASE_TO_LOWER=TRUE;DB_CLOSE_DELAY=-1",
        "spring.datasource.driver-class-name=org.h2.Driver",
        "spring.datasource.username=sa",
        "spring.datasource.password=",
        "spring.jpa.hibernate.ddl-auto=create-drop",
        "spring.jpa.show-sql=false",
        "spring.config.import="
})
@Transactional(propagation = Propagation.NOT_SUPPORTED)
class NotificationJobStateServiceIntegrationTest {

    @SpringBootApplication
    @EntityScan(basePackageClasses = NotificationJob.class)
    @EnableJpaRepositories(
            basePackageClasses = NotificationJobRepository.class,
            excludeFilters = @ComponentScan.Filter(
                    type = FilterType.ASSIGNABLE_TYPE,
                    classes = UserNotificationRepository.class
            )
    )
    @Import({PersistenceConfig.class, NotificationJobStateService.class, NotificationJobJdbcRepository.class})
    static class TestConfig {
    }

    @Autowired
    private NotificationJobStateService stateService;

    @Autowired
    private NotificationJobRepository repository;

    @Autowired
    private NotificationJobJdbcRepository jdbcRepository;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @BeforeEach
    void cleanUp() {
        repository.deleteAll();
    }

    @Test
    @DisplayName("새벽 3시 적재된 작업을 12시에 선점하면 processingStartedAt/updatedAt이 갱신되어 12시 1분 좀비 복구에 오판되지 않는다")
    void claimUpdatesTimestamps_andPreventsFalseZombieRecovery() {
        LocalDateTime preloadTime = LocalDateTime.of(2026, 5, 1, 3, 0, 0);
        LocalDateTime targetTime = LocalDateTime.of(2026, 5, 1, 12, 0, 0);
        LocalDateTime claimTime = LocalDateTime.of(2026, 5, 1, 12, 0, 5);
        LocalDateTime oneMinuteLater = LocalDateTime.of(2026, 5, 1, 12, 1, 5);

        jdbcTemplate.update(
                """
                INSERT INTO notification_jobs
                (user_id, token, subscription_name, target_datetime, status, retry_count, created_at, updated_at)
                VALUES (?, ?, ?, ?, 'PENDING', 0, ?, ?)
                """,
                1L, "token-0300", "점심 도시락 구독", Timestamp.valueOf(targetTime),
                Timestamp.valueOf(preloadTime), Timestamp.valueOf(preloadTime)
        );

        List<ClaimedNotificationJob> claimed = stateService.claimPendingBatch(claimTime, 500);
        assertThat(claimed).hasSize(1);

        NotificationJob afterClaim = repository.findById(claimed.get(0).id()).orElseThrow();
        assertThat(afterClaim.getStatus()).isEqualTo(JobStatus.PROCESSING);
        assertThat(afterClaim.getProcessingStartedAt()).isEqualTo(claimTime);
        assertThat(afterClaim.getUpdatedAt()).isEqualTo(claimTime);

        // 기존 버그라면 updated_at이 새벽 3시 그대로라 12:01에 즉시 PENDING으로 되돌아가 중복 발송됨
        ZombieRecoveryResult earlyCheck = stateService.recoverZombieJobs(oneMinuteLater, 10, 3);
        assertThat(earlyCheck.requeuedCount()).isZero();
        assertThat(earlyCheck.failedCount()).isZero();

        NotificationJob stillProcessing = repository.findById(claimed.get(0).id()).orElseThrow();
        assertThat(stillProcessing.getStatus()).isEqualTo(JobStatus.PROCESSING);
        assertThat(stillProcessing.getRetryCount()).isZero();
    }

    @Test
    @DisplayName("PROCESSING 상태로 10분 이상 멈춘 좀비 작업은 재시도 한도 내에서 PENDING으로 복구되고, 한도 도달 시 FAILED로 확정된다")
    void recoverZombieJobs_requeuesRetryableAndFailsExhausted() {
        LocalDateTime claimTime = LocalDateTime.of(2026, 5, 1, 12, 0, 0);
        LocalDateTime afterElevenMinutes = LocalDateTime.of(2026, 5, 1, 12, 11, 0);

        jdbcTemplate.update(
                """
                INSERT INTO notification_jobs
                (user_id, token, subscription_name, target_datetime, status, retry_count, processing_started_at, created_at, updated_at)
                VALUES (?, ?, ?, ?, 'PROCESSING', 0, ?, ?, ?)
                """,
                1L, "token-retryable", "구독A", Timestamp.valueOf(claimTime),
                Timestamp.valueOf(claimTime), Timestamp.valueOf(claimTime), Timestamp.valueOf(claimTime)
        );
        jdbcTemplate.update(
                """
                INSERT INTO notification_jobs
                (user_id, token, subscription_name, target_datetime, status, retry_count, processing_started_at, created_at, updated_at)
                VALUES (?, ?, ?, ?, 'PROCESSING', 2, ?, ?, ?)
                """,
                2L, "token-exhausted", "구독B", Timestamp.valueOf(claimTime),
                Timestamp.valueOf(claimTime), Timestamp.valueOf(claimTime), Timestamp.valueOf(claimTime)
        );

        ZombieRecoveryResult result = stateService.recoverZombieJobs(afterElevenMinutes, 10, 3);

        assertThat(result.requeuedCount()).isEqualTo(1);
        assertThat(result.failedCount()).isEqualTo(1);

        List<NotificationJob> all = repository.findAll();
        NotificationJob retryable = all.stream().filter(j -> j.getToken().equals("token-retryable")).findFirst().orElseThrow();
        NotificationJob exhausted = all.stream().filter(j -> j.getToken().equals("token-exhausted")).findFirst().orElseThrow();

        assertThat(retryable.getStatus()).isEqualTo(JobStatus.PENDING);
        assertThat(retryable.getRetryCount()).isEqualTo(1);
        assertThat(retryable.getProcessingStartedAt()).isNull();
        assertThat(retryable.getUpdatedAt()).isEqualTo(afterElevenMinutes);

        assertThat(exhausted.getStatus()).isEqualTo(JobStatus.FAILED);
        assertThat(exhausted.getRetryCount()).isEqualTo(3);
        assertThat(exhausted.getProcessingStartedAt()).isNull();
        assertThat(exhausted.getUpdatedAt()).isEqualTo(afterElevenMinutes);
    }

    @Test
    @DisplayName("일시 실패로 재시도 예약된 작업은 nextRetryAt 이전에는 재선점되지 않고, 도래 후 선점된다")
    void retryBackoffPreventsTightSpinRetry() {
        LocalDateTime t0 = LocalDateTime.of(2026, 5, 1, 12, 0, 0);
        LocalDateTime nextRetryAt = LocalDateTime.of(2026, 5, 1, 12, 1, 0);

        NotificationJob saved = repository.save(new NotificationJob(1L, "token-backoff", "구독C", t0));

        List<ClaimedNotificationJob> firstClaim = stateService.claimPendingBatch(t0, 500);
        assertThat(firstClaim).extracting(ClaimedNotificationJob::id).containsExactly(saved.getId());

        stateService.recordBatchOutcome(
                List.of(),
                List.of(),
                List.of(saved.getId()),
                List.of(),
                t0.plusSeconds(2),
                nextRetryAt
        );

        // 같은 발송 주기 내(12:00:30)에는 다시 집히지 않음
        assertThat(stateService.claimPendingBatch(t0.plusSeconds(30), 500)).isEmpty();

        // 백오프 경과 후(12:01:00) 정상 재선점
        List<ClaimedNotificationJob> secondClaim = stateService.claimPendingBatch(nextRetryAt, 500);
        assertThat(secondClaim).hasSize(1);
        assertThat(secondClaim.get(0).retryCount()).isEqualTo(1);
    }

    @Test
    @DisplayName("배치 결과 반영 시 SUCCESS/INVALID_TOKEN/PENDING(재시도)/FAILED 상태와 updatedAt이 정확히 저장된다")
    void recordBatchOutcomeUpdatesAllCategories() {
        LocalDateTime t0 = LocalDateTime.of(2026, 5, 1, 12, 0, 0);
        LocalDateTime completedAt = t0.plusSeconds(5);

        NotificationJob j1 = repository.save(new NotificationJob(1L, "tok-1", "구독1", t0));
        NotificationJob j2 = repository.save(new NotificationJob(2L, "tok-2", "구독2", t0));
        NotificationJob j3 = repository.save(new NotificationJob(3L, "tok-3", "구독3", t0));
        NotificationJob j4 = repository.save(new NotificationJob(4L, "tok-4", "구독4", t0));

        List<ClaimedNotificationJob> claimed = stateService.claimPendingBatch(t0, 500);
        assertThat(claimed).hasSize(4);

        stateService.recordBatchOutcome(
                List.of(j1.getId()),
                List.of(j2.getId()),
                List.of(j3.getId()),
                List.of(j4.getId()),
                completedAt,
                completedAt.plusMinutes(1)
        );

        assertThat(repository.findById(j1.getId()).orElseThrow().getStatus()).isEqualTo(JobStatus.SUCCESS);
        assertThat(repository.findById(j2.getId()).orElseThrow().getStatus()).isEqualTo(JobStatus.INVALID_TOKEN);

        NotificationJob retried = repository.findById(j3.getId()).orElseThrow();
        assertThat(retried.getStatus()).isEqualTo(JobStatus.PENDING);
        assertThat(retried.getRetryCount()).isEqualTo(1);
        assertThat(retried.getNextRetryAt()).isEqualTo(completedAt.plusMinutes(1));

        NotificationJob failed = repository.findById(j4.getId()).orElseThrow();
        assertThat(failed.getStatus()).isEqualTo(JobStatus.FAILED);
        assertThat(failed.getRetryCount()).isEqualTo(1);
        assertThat(failed.getUpdatedAt()).isEqualTo(completedAt);
    }

    @Test
    @DisplayName("bulkInsertIgnore는 중복 작업을 무시하고 retry_count=0, status=PENDING으로 적재한다")
    void bulkInsertIgnoreInitializesRetryCountAndIgnoresDuplicates() {
        LocalDateTime target = LocalDateTime.of(2026, 5, 1, 12, 30, 0);
        NotificationJob job = new NotificationJob(10L, "dup-token", "구독D", target);

        jdbcRepository.bulkInsertIgnore(List.of(job, job));

        List<NotificationJob> all = repository.findAll();
        assertThat(all).hasSize(1);
        assertThat(all.get(0).getStatus()).isEqualTo(JobStatus.PENDING);
        assertThat(all.get(0).getRetryCount()).isZero();
    }
}
