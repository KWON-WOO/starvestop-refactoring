package com.allforone.starvestop.domain.notification.scheduler;

import com.allforone.starvestop.domain.notification.dto.PreloadResult;
import com.allforone.starvestop.domain.notification.enums.JobStatus;
import com.allforone.starvestop.domain.notification.service.NotificationJobService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.Clock;
import java.time.LocalDateTime;
import java.util.List;

@Slf4j
@Component
@RequiredArgsConstructor
public class DailyNotificationScheduler {

    private static final long LOG_RETENTION_DAYS = 7L;

    private final NotificationJobService jobService;
    private final Clock clock;

    @Scheduled(cron = "0 0 3 * * *", zone = "Asia/Seoul")
    public void preloadToday() {
        preload();
    }

    @Scheduled(cron = "0 0 4 * * *", zone = "Asia/Seoul")
    public void cleanupOldNotifications() {
        LocalDateTime oneWeekAgo = LocalDateTime.now(clock).minusDays(LOG_RETENTION_DAYS);

        // 상태가 PENDING/PROCESSING이 아니면서, 타겟 시간이 7일 이상 지난 데이터 삭제
        int deletedCount = jobService.deleteOldJobs(
                List.of(JobStatus.SUCCESS, JobStatus.INVALID_TOKEN, JobStatus.FAILED),
                oneWeekAgo);

        log.info("알림 발송 로그 {}건 삭제 (기준 시각={})", deletedCount, oneWeekAgo);
    }

    public void preload() {
        long cursor = 0;
        while (true) {
            PreloadResult result = jobService.preload(cursor);
            if (!result.dtoList().isEmpty()) {
                jobService.saveJobList(result.dtoList());
            }

            if (!result.hasNext()) {
                break;
            }
            cursor = result.nextCursor();
        }
    }
}
