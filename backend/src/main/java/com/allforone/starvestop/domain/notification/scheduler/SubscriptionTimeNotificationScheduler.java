package com.allforone.starvestop.domain.notification.scheduler;

import com.allforone.starvestop.domain.notification.service.NotificationJobService;
import lombok.RequiredArgsConstructor;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.Clock;
import java.time.LocalDateTime;

@Component
@RequiredArgsConstructor
public class SubscriptionTimeNotificationScheduler {

    private final NotificationJobService notificationJobService;
    private final Clock clock;

    @Scheduled(cron = "0 * * * * *", zone = "Asia/Seoul")
    public void sweepPendingNotifications() {
        notificationJobService.sendNotificationJob(LocalDateTime.now(clock));
    }

    @Scheduled(fixedDelayString = "${fcm.zombie.recovery-delay-ms:60000}")
    public void recoverZombieNotifications() {
        notificationJobService.recoverZombieJobs(LocalDateTime.now(clock));
    }
}
