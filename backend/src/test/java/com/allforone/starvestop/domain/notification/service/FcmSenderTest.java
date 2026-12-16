package com.allforone.starvestop.domain.notification.service;

import com.allforone.starvestop.common.exception.CustomException;
import com.allforone.starvestop.common.exception.ErrorCode;
import com.allforone.starvestop.domain.notification.dto.FcmMessageResult;
import com.google.api.core.SettableApiFuture;
import com.google.firebase.messaging.BatchResponse;
import com.google.firebase.messaging.FirebaseMessaging;
import com.google.firebase.messaging.FirebaseMessagingException;
import com.google.firebase.messaging.Message;
import com.google.firebase.messaging.MessagingErrorCode;
import com.google.firebase.messaging.SendResponse;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class FcmSenderTest {

    @Mock
    private FirebaseMessaging firebaseMessaging;

    private ThreadPoolTaskExecutor fcmThreadPool;

    @BeforeEach
    void setUp() {
        fcmThreadPool = new ThreadPoolTaskExecutor();
        fcmThreadPool.setCorePoolSize(4);
        fcmThreadPool.setMaxPoolSize(4);
        fcmThreadPool.setQueueCapacity(16);
        fcmThreadPool.setThreadNamePrefix("FCM-Async-");
        fcmThreadPool.initialize();
    }

    @AfterEach
    void tearDown() {
        fcmThreadPool.shutdown();
    }

    @Test
    @DisplayName("RealFcmSender.sendAllAsync는 ApiFuture를 블로킹(.get) 없이 CompletableFuture로 브릿징하고 fcmThreadPool에서 콜백을 실행한다")
    void realFcmSender_bridgesApiFutureNonBlockinglyOnDedicatedPool() throws Exception {
        SettableApiFuture<BatchResponse> apiFuture = SettableApiFuture.create();
        List<Message> messages = List.of(
                Message.builder().setToken("t1").build(),
                Message.builder().setToken("t2").build()
        );
        when(firebaseMessaging.sendEachAsync(messages)).thenReturn(apiFuture);

        RealFcmSender sender = new RealFcmSender(fcmThreadPool, () -> firebaseMessaging);

        CompletableFuture<List<FcmMessageResult>> future = sender.sendAllAsync(messages);
        // ApiFuture가 아직 완료되지 않았어도 sendAllAsync가 즉시 미완료 Future를 반환해야 함(논블로킹)
        assertThat(future.isDone()).isFalse();

        AtomicReference<String> completionThread = new AtomicReference<>();
        CompletableFuture<List<FcmMessageResult>> observed = future.whenComplete((r, e) ->
                completionThread.set(Thread.currentThread().getName())
        );

        SendResponse okResponse = mock(SendResponse.class);
        when(okResponse.isSuccessful()).thenReturn(true);

        SendResponse unregResponse = mock(SendResponse.class);
        FirebaseMessagingException unregException = mock(FirebaseMessagingException.class);
        when(unregResponse.isSuccessful()).thenReturn(false);
        when(unregResponse.getException()).thenReturn(unregException);
        when(unregException.getMessagingErrorCode()).thenReturn(MessagingErrorCode.UNREGISTERED);

        BatchResponse batchResponse = mock(BatchResponse.class);
        when(batchResponse.getResponses()).thenReturn(List.of(okResponse, unregResponse));

        apiFuture.set(batchResponse);

        List<FcmMessageResult> results = observed.get(3, TimeUnit.SECONDS);
        assertThat(results).hasSize(2);
        assertThat(results.get(0).isSuccessful()).isTrue();
        assertThat(results.get(1).isSuccessful()).isFalse();
        assertThat(results.get(1).getErrorCode()).isEqualTo("UNREGISTERED");
        assertThat(completionThread.get()).startsWith("FCM-Async-");
    }

    @Test
    @DisplayName("RealFcmSender.sendAllAsync는 ApiFuture 실패 시 CustomException(NOTIFICATION_SEND_FAIL)으로 예외 완료된다")
    void realFcmSender_completesExceptionallyOnApiFutureFailure() {
        SettableApiFuture<BatchResponse> apiFuture = SettableApiFuture.create();
        List<Message> messages = List.of(Message.builder().setToken("t1").build());
        when(firebaseMessaging.sendEachAsync(messages)).thenReturn(apiFuture);

        RealFcmSender sender = new RealFcmSender(fcmThreadPool, () -> firebaseMessaging);
        CompletableFuture<List<FcmMessageResult>> future = sender.sendAllAsync(messages);

        apiFuture.setException(new RuntimeException("network timeout"));

        assertThatThrownBy(future::join)
                .isInstanceOf(CompletionException.class)
                .hasCauseInstanceOf(CustomException.class)
                .extracting(Throwable::getCause)
                .extracting(c -> ((CustomException) c).getErrorCode())
                .isEqualTo(ErrorCode.NOTIFICATION_SEND_FAIL);
    }

    @Test
    @DisplayName("DummyFcmSender.sendAllAsync는 공용 ForkJoinPool이 아닌 주입된 fcmThreadPool에서 실행된다")
    void dummyFcmSender_runsOnInjectedFcmThreadPool() throws Exception {
        AtomicReference<String> executedThread = new AtomicReference<>();
        DummyFcmSender sender = new DummyFcmSender(command -> fcmThreadPool.execute(() -> {
            executedThread.set(Thread.currentThread().getName());
            command.run();
        }));

        List<Message> messages = List.of(Message.builder().setToken("t1").build());
        List<FcmMessageResult> results = sender.sendAllAsync(messages).get(3, TimeUnit.SECONDS);

        assertThat(results).hasSize(1);
        assertThat(executedThread.get()).startsWith("FCM-Async-");
    }
}
