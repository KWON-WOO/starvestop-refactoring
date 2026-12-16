package com.allforone.starvestop.domain.notification.service;

import com.allforone.starvestop.common.exception.CustomException;
import com.allforone.starvestop.common.exception.ErrorCode;
import com.allforone.starvestop.domain.notification.dto.FcmMessageResult;
import com.google.firebase.messaging.Message;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.concurrent.ThreadLocalRandom;

@Slf4j
@Component
@Profile({"local", "test"})
public class DummyFcmSender implements FcmSender {

    private static final int MEAN_LATENCY_MS = 700; // 실측 평균 지연시간 700ms
    private static final int STD_DEV_MS = 100;      // 표준 편차 100ms

    private final Executor fcmThreadPool;

    public DummyFcmSender(@Qualifier("fcmThreadPool") Executor fcmThreadPool) {
        this.fcmThreadPool = fcmThreadPool;
    }

    @Override
    public CompletableFuture<List<FcmMessageResult>> sendAllAsync(List<Message> messageList) {
        return CompletableFuture.supplyAsync(() -> {
            try {
                Thread.sleep(nextSimulatedDelayMs());
                return generateMockResultList(messageList.size());
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new CustomException(ErrorCode.ASYNC_ERROR);
            }
        }, fcmThreadPool);
    }

    @Override
    public List<FcmMessageResult> sendAllSync(List<Message> messageList) throws InterruptedException {
        Thread.sleep(nextSimulatedDelayMs());
        return generateMockResultList(messageList.size());
    }

    private long nextSimulatedDelayMs() {
        long simulatedDelay = (long) (ThreadLocalRandom.current().nextGaussian() * STD_DEV_MS + MEAN_LATENCY_MS);
        return Math.max(400, Math.min(1000, simulatedDelay));
    }

    private List<FcmMessageResult> generateMockResultList(int size) {
        List<FcmMessageResult> resultList = new ArrayList<>(size);
        ThreadLocalRandom random = ThreadLocalRandom.current();
        for (int i = 0; i < size; ++i) {
            boolean isSuccess = random.nextInt(100) > 0;
            resultList.add(new FcmMessageResult(isSuccess, isSuccess ? null : "UNREGISTERED"));
        }
        return resultList;
    }
}
