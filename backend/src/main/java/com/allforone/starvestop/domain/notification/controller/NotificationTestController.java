package com.allforone.starvestop.domain.notification.controller;

import com.allforone.starvestop.domain.notification.dto.NotificationDispatchSummary;
import com.allforone.starvestop.domain.notification.dto.ZombieRecoveryResult;
import com.allforone.starvestop.domain.notification.scheduler.DailyNotificationScheduler;
import com.allforone.starvestop.domain.notification.service.NotificationJobService;
import lombok.RequiredArgsConstructor;
import org.springframework.context.annotation.Profile;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.time.Clock;
import java.time.LocalDateTime;

/**
 * 로컬 성능 비교 및 수동 검증 전용 알림 컨트롤러.
 * 운영(dev/prod) 프로파일에서는 빈으로 등록되지 않아 비인가 대량 발송·프리로드 호출을 원천 차단한다.
 */
@Profile("local")
@RestController
@RequiredArgsConstructor
@RequestMapping("/notifications/test")
public class NotificationTestController {

    private final NotificationJobService notificationJobService;
    private final DailyNotificationScheduler dailyNotificationScheduler;
    private final Clock clock;

    @PostMapping
    public NotificationDispatchSummary test() {
        return notificationJobService.sendNotificationJob(LocalDateTime.now(clock));
    }

    @PostMapping("/overhead/async")
    public NotificationDispatchSummary testAsyncNetworkOverheadTest() {
        return notificationJobService.asyncTest(LocalDateTime.now(clock));
    }

    @PostMapping("/overhead/sync")
    public NotificationDispatchSummary testSyncNetworkOverheadTest() {
        return notificationJobService.syncTest(LocalDateTime.now(clock));
    }

    @PostMapping("/zombiejob")
    public ZombieRecoveryResult testRecoverZombieJobs() {
        return notificationJobService.recoverZombieJobs(LocalDateTime.now(clock));
    }

    @PostMapping("/preloading")
    public void testPreloading() {
        dailyNotificationScheduler.preload();
    }
}
