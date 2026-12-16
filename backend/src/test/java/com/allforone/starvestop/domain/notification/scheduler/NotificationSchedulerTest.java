package com.allforone.starvestop.domain.notification.scheduler;

import com.allforone.starvestop.domain.notification.enums.JobStatus;
import com.allforone.starvestop.domain.notification.service.NotificationJobService;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.time.Clock;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.List;

import static org.mockito.Mockito.verify;

@ExtendWith(MockitoExtension.class)
class NotificationSchedulerTest {

    private static final ZoneId KST = ZoneId.of("Asia/Seoul");
    private static final LocalDateTime FIXED_NOW = LocalDateTime.of(2026, 5, 10, 4, 0, 0);

    @Mock
    private NotificationJobService notificationJobService;

    @Test
    @DisplayName("운영 스케줄러는 비동기 발송(sendNotificationJob)과 좀비 복구(recoverZombieJobs)를 모두 호출한다")
    void subscriptionScheduler_triggersAsyncDispatchAndZombieRecovery() {
        Clock fixedClock = Clock.fixed(FIXED_NOW.atZone(KST).toInstant(), KST);
        SubscriptionTimeNotificationScheduler scheduler =
                new SubscriptionTimeNotificationScheduler(notificationJobService, fixedClock);

        scheduler.sweepPendingNotifications();
        scheduler.recoverZombieNotifications();

        verify(notificationJobService).sendNotificationJob(FIXED_NOW);
        verify(notificationJobService).recoverZombieJobs(FIXED_NOW);
    }

    @Test
    @DisplayName("일일 정리 스케줄러는 정확히 7일 이전의 완료·실패·무효토큰 로그만 삭제한다")
    void dailyScheduler_deletesLogsOlderThanSevenDays() {
        Clock fixedClock = Clock.fixed(FIXED_NOW.atZone(KST).toInstant(), KST);
        DailyNotificationScheduler scheduler = new DailyNotificationScheduler(notificationJobService, fixedClock);

        scheduler.cleanupOldNotifications();

        verify(notificationJobService).deleteOldJobs(
                List.of(JobStatus.SUCCESS, JobStatus.INVALID_TOKEN, JobStatus.FAILED),
                FIXED_NOW.minusDays(7)
        );
    }
}
