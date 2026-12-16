package com.allforone.starvestop.domain.notification.service;

import com.allforone.starvestop.common.exception.CustomException;
import com.allforone.starvestop.common.exception.ErrorCode;
import com.allforone.starvestop.domain.notification.dto.FcmMessageResult;
import com.google.api.core.ApiFuture;
import com.google.api.core.ApiFutureCallback;
import com.google.api.core.ApiFutures;
import com.google.firebase.messaging.BatchResponse;
import com.google.firebase.messaging.FirebaseMessaging;
import com.google.firebase.messaging.FirebaseMessagingException;
import com.google.firebase.messaging.Message;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.function.Supplier;

@Slf4j
@Component
@Profile({"!local & !test"})
public class RealFcmSender implements FcmSender {

    private final Executor fcmThreadPool;
    private final Supplier<FirebaseMessaging> firebaseMessagingSupplier;

    @Autowired
    public RealFcmSender(@Qualifier("fcmThreadPool") Executor fcmThreadPool) {
        this(fcmThreadPool, FirebaseMessaging::getInstance);
    }

    RealFcmSender(Executor fcmThreadPool, Supplier<FirebaseMessaging> firebaseMessagingSupplier) {
        this.fcmThreadPool = fcmThreadPool;
        this.firebaseMessagingSupplier = firebaseMessagingSupplier;
    }

    /**
     * Firebase SDK의 비동기 ApiFuture를 워커 스레드 블로킹(.get()) 없이 CompletableFuture로 브릿징한다.
     * 완료 콜백은 전용 fcmThreadPool에서 실행해 ForkJoinPool.commonPool 점유를 막는다.
     */
    @Override
    public CompletableFuture<List<FcmMessageResult>> sendAllAsync(List<Message> messageList) {
        CompletableFuture<List<FcmMessageResult>> resultFuture = new CompletableFuture<>();
        try {
            ApiFuture<BatchResponse> apiFuture = firebaseMessagingSupplier.get().sendEachAsync(messageList);
            ApiFutures.addCallback(apiFuture, new ApiFutureCallback<>() {
                @Override
                public void onSuccess(BatchResponse response) {
                    try {
                        resultFuture.complete(mapToCustomResult(response));
                    } catch (Exception e) {
                        resultFuture.completeExceptionally(new CustomException(ErrorCode.NOTIFICATION_SEND_FAIL));
                    }
                }

                @Override
                public void onFailure(Throwable t) {
                    log.error("[FCM] 비동기 배치 발송 실패", t);
                    resultFuture.completeExceptionally(new CustomException(ErrorCode.NOTIFICATION_SEND_FAIL));
                }
            }, fcmThreadPool);
        } catch (Exception e) {
            log.error("[FCM] 비동기 배치 요청 생성 실패", e);
            resultFuture.completeExceptionally(new CustomException(ErrorCode.NOTIFICATION_SEND_FAIL));
        }
        return resultFuture;
    }

    @Override
    public List<FcmMessageResult> sendAllSync(List<Message> messageList) throws FirebaseMessagingException {
        BatchResponse response = firebaseMessagingSupplier.get().sendEach(messageList);
        return mapToCustomResult(response);
    }

    private List<FcmMessageResult> mapToCustomResult(BatchResponse response) {
        return response.getResponses().stream()
                .map(res -> {
                    if (res.isSuccessful()) {
                        return new FcmMessageResult(true, null);
                    }

                    String errorCode = "UNKNOWN_ERROR";
                    if (res.getException() != null && res.getException().getMessagingErrorCode() != null) {
                        errorCode = res.getException().getMessagingErrorCode().name();
                    } else if (res.getException() != null && res.getException().getErrorCode() != null) {
                        errorCode = res.getException().getErrorCode().name();
                    }

                    return new FcmMessageResult(false, errorCode);
                })
                .toList();
    }
}
