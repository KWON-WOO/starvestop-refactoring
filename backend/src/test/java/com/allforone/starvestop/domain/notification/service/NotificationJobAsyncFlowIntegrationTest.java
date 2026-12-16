package com.allforone.starvestop.domain.notification.service;

import com.allforone.starvestop.common.config.AsyncConfig;
import com.allforone.starvestop.common.config.PersistenceConfig;
import com.allforone.starvestop.common.config.QueryDslConfig;
import com.allforone.starvestop.common.enums.UserRole;
import com.allforone.starvestop.domain.notification.dto.FcmMessageResult;
import com.allforone.starvestop.domain.notification.dto.NotificationDispatchSummary;
import com.allforone.starvestop.domain.notification.entity.NotificationJob;
import com.allforone.starvestop.domain.notification.entity.UserNotification;
import com.allforone.starvestop.domain.notification.enums.JobStatus;
import com.allforone.starvestop.domain.notification.enums.NotificationPlatformType;
import com.allforone.starvestop.domain.notification.repository.NotificationJobJdbcRepository;
import com.allforone.starvestop.domain.notification.repository.NotificationJobRepository;
import com.allforone.starvestop.domain.notification.repository.UserNotificationRepository;
import com.allforone.starvestop.domain.subscription.repository.SubscriptionTimeRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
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

import java.time.Clock;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.when;

@DataJpaTest
@ActiveProfiles("test")
@ContextConfiguration(classes = NotificationJobAsyncFlowIntegrationTest.TestConfig.class)
@AutoConfigureTestDatabase(replace = AutoConfigureTestDatabase.Replace.NONE)
@TestPropertySource(properties = {
        "spring.datasource.url=jdbc:h2:mem:notification_flow_test;MODE=MySQL;DATABASE_TO_LOWER=TRUE;DB_CLOSE_DELAY=-1",
        "spring.datasource.driver-class-name=org.h2.Driver",
        "spring.datasource.username=sa",
        "spring.datasource.password=",
        "spring.jpa.hibernate.ddl-auto=create-drop",
        "spring.jpa.show-sql=false",
        "spring.config.import="
})
@Transactional(propagation = Propagation.NOT_SUPPORTED)
class NotificationJobAsyncFlowIntegrationTest {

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
    private NotificationJobService notificationJobService;

    @Autowired
    private NotificationJobRepository notificationJobRepository;

    @Autowired
    private UserNotificationRepository userNotificationRepository;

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
        userNotificationRepository.deleteAll();
    }

    @Test
    @DisplayName("비동기 발송 전체 흐름: SUCCESS/INVALID_TOKEN/재시도 반영, 무효 토큰 REQUIRES_NEW 삭제, 백오프 후 재발송 성공까지 종단 검증")
    void endToEndAsyncDispatchFlow() {
        userNotificationRepository.save(UserNotification.createToken(1L, "tok-ok", NotificationPlatformType.WEB, UserRole.USER));
        userNotificationRepository.save(UserNotification.createToken(2L, "tok-unreg", NotificationPlatformType.WEB, UserRole.USER));
        userNotificationRepository.save(UserNotification.createToken(3L, "tok-retry", NotificationPlatformType.WEB, UserRole.USER));

        NotificationJob okJob = notificationJobRepository.save(new NotificationJob(1L, "tok-ok", "점심구독", FIXED_NOW));
        NotificationJob unregJob = notificationJobRepository.save(new NotificationJob(2L, "tok-unreg", "점심구독", FIXED_NOW));
        NotificationJob retryJob = notificationJobRepository.save(new NotificationJob(3L, "tok-retry", "점심구독", FIXED_NOW));

        when(fcmSender.sendAllAsync(anyList()))
                .thenAnswer(inv -> CompletableFuture.supplyAsync(() -> List.of(
                        new FcmMessageResult(true, null),
                        new FcmMessageResult(false, "UNREGISTERED"),
                        new FcmMessageResult(false, "UNAVAILABLE")
                ), fcmThreadPool))
                .thenAnswer(inv -> CompletableFuture.supplyAsync(() -> List.of(
                        new FcmMessageResult(true, null)
                ), fcmThreadPool));

        // 1차 발송 (12:00)
        NotificationDispatchSummary first = notificationJobService.sendNotificationJob(FIXED_NOW);
        assertThat(first.successCount()).isEqualTo(1);
        assertThat(first.invalidTokenCount()).isEqualTo(1);
        assertThat(first.retriedCount()).isEqualTo(1);
        assertThat(first.failedCount()).isZero();

        assertThat(notificationJobRepository.findById(okJob.getId()).orElseThrow().getStatus())
                .isEqualTo(JobStatus.SUCCESS);
        assertThat(notificationJobRepository.findById(unregJob.getId()).orElseThrow().getStatus())
                .isEqualTo(JobStatus.INVALID_TOKEN);

        NotificationJob pendingRetry = notificationJobRepository.findById(retryJob.getId()).orElseThrow();
        assertThat(pendingRetry.getStatus()).isEqualTo(JobStatus.PENDING);
        assertThat(pendingRetry.getRetryCount()).isEqualTo(1);
        assertThat(pendingRetry.getNextRetryAt()).isEqualTo(FIXED_NOW.plusMinutes(1));

        // 무효 토큰만 실제로 user_notifications에서 삭제됐고 정상 토큰은 유지됨 (트랜잭션 예외 없이 완료)
        assertThat(userNotificationRepository.findAll())
                .extracting(UserNotification::getToken)
                .containsExactlyInAnyOrder("tok-ok", "tok-retry");

        // 백오프 전(12:00:30)에는 재선점되지 않음
        NotificationDispatchSummary beforeBackoff = notificationJobService.sendNotificationJob(FIXED_NOW.plusSeconds(30));
        assertThat(beforeBackoff.totalDispatched()).isZero();

        // 2차 발송 (12:01): 백오프가 지난 재시도 작업이 정상 발송되어 SUCCESS로 확정됨
        NotificationDispatchSummary second = notificationJobService.sendNotificationJob(FIXED_NOW.plusMinutes(1));
        assertThat(second.totalDispatched()).isEqualTo(1);
        assertThat(second.successCount()).isEqualTo(1);

        assertThat(notificationJobRepository.findById(retryJob.getId()).orElseThrow().getStatus())
                .isEqualTo(JobStatus.SUCCESS);
    }
}
