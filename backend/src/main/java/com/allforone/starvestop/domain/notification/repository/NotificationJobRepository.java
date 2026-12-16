package com.allforone.starvestop.domain.notification.repository;

import com.allforone.starvestop.domain.notification.entity.NotificationJob;
import com.allforone.starvestop.domain.notification.enums.JobStatus;
import jakarta.persistence.LockModeType;
import jakarta.persistence.QueryHint;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.jpa.repository.QueryHints;
import org.springframework.data.repository.query.Param;

import java.time.LocalDateTime;
import java.util.List;

public interface NotificationJobRepository extends JpaRepository<NotificationJob, Long> {

    /**
     * 발송 대상 PENDING 작업을 행 잠금(SKIP LOCKED)으로 선점 조회한다.
     * 다중 인스턴스·중첩 스케줄러가 같은 배치를 중복으로 집는 것을 막는다.
     */
    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @QueryHints(@QueryHint(name = "jakarta.persistence.lock.timeout", value = "-2"))
    @Query("""
            SELECT n
            FROM NotificationJob n
            WHERE n.status = :status
              AND n.targetDatetime <= :now
              AND (n.nextRetryAt IS NULL OR n.nextRetryAt <= :now)
            ORDER BY n.id ASC
            """)
    List<NotificationJob> findClaimableJobs(
            @Param("status") JobStatus status,
            @Param("now") LocalDateTime now,
            Pageable pageable
    );

    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query("""
            UPDATE NotificationJob n
            SET n.status = :newStatus,
                n.processingStartedAt = :now,
                n.updatedAt = :now
            WHERE n.id IN :idList
              AND n.status = :expectedStatus
            """)
    int markProcessingByIds(
            @Param("idList") List<Long> idList,
            @Param("expectedStatus") JobStatus expectedStatus,
            @Param("newStatus") JobStatus newStatus,
            @Param("now") LocalDateTime now
    );

    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query("""
            UPDATE NotificationJob n
            SET n.status = :newStatus,
                n.processingStartedAt = NULL,
                n.nextRetryAt = NULL,
                n.updatedAt = :now
            WHERE n.id IN :idList
              AND n.status = :expectedStatus
            """)
    int updateTerminalStatusByIds(
            @Param("idList") List<Long> idList,
            @Param("expectedStatus") JobStatus expectedStatus,
            @Param("newStatus") JobStatus newStatus,
            @Param("now") LocalDateTime now
    );

    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query("""
            UPDATE NotificationJob n
            SET n.status = :pendingStatus,
                n.retryCount = n.retryCount + 1,
                n.processingStartedAt = NULL,
                n.nextRetryAt = :nextRetryAt,
                n.updatedAt = :now
            WHERE n.id IN :idList
              AND n.status = :expectedStatus
            """)
    int requeueForRetryByIds(
            @Param("idList") List<Long> idList,
            @Param("expectedStatus") JobStatus expectedStatus,
            @Param("pendingStatus") JobStatus pendingStatus,
            @Param("nextRetryAt") LocalDateTime nextRetryAt,
            @Param("now") LocalDateTime now
    );

    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query("""
            UPDATE NotificationJob n
            SET n.status = :failedStatus,
                n.retryCount = n.retryCount + 1,
                n.processingStartedAt = NULL,
                n.nextRetryAt = NULL,
                n.updatedAt = :now
            WHERE n.id IN :idList
              AND n.status = :expectedStatus
            """)
    int markFailedWithRetryIncrementByIds(
            @Param("idList") List<Long> idList,
            @Param("expectedStatus") JobStatus expectedStatus,
            @Param("failedStatus") JobStatus failedStatus,
            @Param("now") LocalDateTime now
    );

    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query("DELETE FROM NotificationJob n WHERE n.status IN :statusList AND n.targetDatetime < :datetime")
    int deleteOldJobs(
            @Param("statusList") List<JobStatus> statusList,
            @Param("datetime") LocalDateTime datetime
    );

    /**
     * 최대 재시도 횟수에 도달한 좀비 PROCESSING 작업을 FAILED로 확정한다.
     * processingStartedAt을 기준으로 판단하므로 새벽 사전 적재 시각(createdAt/초기 updatedAt)과 혼동하지 않는다.
     */
    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query("""
            UPDATE NotificationJob n
            SET n.status = :failedStatus,
                n.retryCount = n.retryCount + 1,
                n.processingStartedAt = NULL,
                n.nextRetryAt = NULL,
                n.updatedAt = :now
            WHERE n.status = :processingStatus
              AND COALESCE(n.processingStartedAt, n.updatedAt) <= :cutoff
              AND n.retryCount + 1 >= :maxRetryCount
            """)
    int failExhaustedZombieJobs(
            @Param("processingStatus") JobStatus processingStatus,
            @Param("failedStatus") JobStatus failedStatus,
            @Param("cutoff") LocalDateTime cutoff,
            @Param("maxRetryCount") int maxRetryCount,
            @Param("now") LocalDateTime now
    );

    /**
     * 재시도 여유가 남은 좀비 PROCESSING 작업을 PENDING으로 되돌리고 retryCount를 증가시킨다.
     */
    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query("""
            UPDATE NotificationJob n
            SET n.status = :pendingStatus,
                n.retryCount = n.retryCount + 1,
                n.processingStartedAt = NULL,
                n.nextRetryAt = :now,
                n.updatedAt = :now
            WHERE n.status = :processingStatus
              AND COALESCE(n.processingStartedAt, n.updatedAt) <= :cutoff
              AND n.retryCount + 1 < :maxRetryCount
            """)
    int requeueZombieJobs(
            @Param("processingStatus") JobStatus processingStatus,
            @Param("pendingStatus") JobStatus pendingStatus,
            @Param("cutoff") LocalDateTime cutoff,
            @Param("maxRetryCount") int maxRetryCount,
            @Param("now") LocalDateTime now
    );
}
