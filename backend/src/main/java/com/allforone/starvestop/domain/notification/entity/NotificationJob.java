package com.allforone.starvestop.domain.notification.entity;


import com.allforone.starvestop.domain.notification.enums.JobStatus;
import jakarta.persistence.*;
import lombok.AccessLevel;
import lombok.Getter;
import lombok.NoArgsConstructor;
import org.springframework.data.annotation.LastModifiedDate;
import org.springframework.data.jpa.domain.support.AuditingEntityListener;

import java.time.LocalDateTime;

@Getter
@Entity
@EntityListeners(AuditingEntityListener.class)
@Table(name = "notification_jobs",
        uniqueConstraints = {
                @UniqueConstraint(
                        name = "nj_target_token_sub",
                        columnNames = {"target_datetime", "token", "subscription_name"}
                )
        },
        indexes = {
                @Index(name = "idx_job_status_target_id", columnList = "status, target_datetime, id"),
                @Index(name = "idx_job_status_processing_started", columnList = "status, processing_started_at"),
                @Index(name = "idx_job_token", columnList = "token")
        })
@NoArgsConstructor(access = AccessLevel.PROTECTED)
public class NotificationJob {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(nullable = false)
    private Long userId;

    @Column(nullable = false)
    private String token;

    @Column(nullable = false)
    private String subscriptionName;

    @Column(nullable = false)
    private LocalDateTime targetDatetime;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false)
    private JobStatus status;

    @Column(nullable = false)
    private int retryCount = 0;

    private LocalDateTime processingStartedAt;

    private LocalDateTime nextRetryAt;

    @Column(updatable = false, nullable = false)
    private LocalDateTime createdAt;

    @LastModifiedDate
    private LocalDateTime updatedAt;

    @PrePersist
    public void prePersist() {
        LocalDateTime now = LocalDateTime.now();
        if (this.createdAt == null) {
            this.createdAt = now;
        }
        if (this.updatedAt == null) {
            this.updatedAt = now;
        }
    }

    public NotificationJob(Long userId, String token, String subscriptionName, LocalDateTime targetDatetime) {
        this.userId = userId;
        this.token = token;
        this.subscriptionName = subscriptionName;
        this.targetDatetime = targetDatetime;
        this.status = JobStatus.PENDING;
        this.retryCount = 0;
    }

    // 상태 변경 메서드
    public void changeStatus(JobStatus newStatus) {
        this.status = newStatus;
    }
}

