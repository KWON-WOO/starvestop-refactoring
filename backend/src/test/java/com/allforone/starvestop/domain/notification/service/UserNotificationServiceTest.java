package com.allforone.starvestop.domain.notification.service;

import com.allforone.starvestop.domain.notification.dto.NotificationDto;
import com.allforone.starvestop.domain.notification.repository.UserNotificationRepository;
import com.allforone.starvestop.domain.order.service.OrderProductService;
import com.allforone.starvestop.domain.owner.service.OwnerService;
import com.allforone.starvestop.domain.payment.service.PaymentService;
import com.allforone.starvestop.domain.user.service.UserService;
import com.google.firebase.messaging.FirebaseMessaging;
import com.google.firebase.messaging.FirebaseMessagingException;
import com.google.firebase.messaging.Message;
import com.google.firebase.messaging.MessagingErrorCode;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.MockedStatic;
import org.mockito.junit.jupiter.MockitoExtension;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class UserNotificationServiceTest {

    @Mock
    private UserNotificationRepository userNotificationRepository;

    @Mock
    private UserService userService;

    @Mock
    private OwnerService ownerService;

    @Mock
    private PaymentService paymentService;

    @Mock
    private ClearNotificationTokenService clearTokenService;

    @Mock
    private OrderProductService orderProductService;

    @InjectMocks
    private UserNotificationService userNotificationService;

    @Test
    @DisplayName("단건 알림 실패 시 MessagingErrorCode가 null이어도 NPE 없이 안전하게 처리하고 토큰을 삭제하지 않는다")
    void sendNotification_handlesNullMessagingErrorCodeSafely() throws Exception {
        NotificationDto dto = mock(NotificationDto.class);
        when(dto.getToken()).thenReturn("tok-null-code");
        when(dto.getTitle()).thenReturn("제목");
        when(dto.getBody()).thenReturn("본문");

        FirebaseMessaging firebaseMessaging = mock(FirebaseMessaging.class);
        FirebaseMessagingException fcmEx = mock(FirebaseMessagingException.class);
        when(fcmEx.getMessagingErrorCode()).thenReturn(null);
        when(firebaseMessaging.send(any(Message.class))).thenThrow(fcmEx);

        try (MockedStatic<FirebaseMessaging> mocked = mockStatic(FirebaseMessaging.class)) {
            mocked.when(FirebaseMessaging::getInstance).thenReturn(firebaseMessaging);

            String result = userNotificationService.sendNotification(dto);

            assertThat(result).isEqualTo("알림 전송에 실패했습니다");
            verify(clearTokenService, never()).invalidToken(any(String.class));
        }
    }

    @Test
    @DisplayName("단건 알림 실패 시 UNREGISTERED 에러면 ClearNotificationTokenService로 무효 토큰을 삭제한다")
    void sendNotification_deletesTokenOnUnregisteredError() throws Exception {
        NotificationDto dto = mock(NotificationDto.class);
        when(dto.getToken()).thenReturn("tok-unreg");
        when(dto.getTitle()).thenReturn("제목");
        when(dto.getBody()).thenReturn("본문");

        FirebaseMessaging firebaseMessaging = mock(FirebaseMessaging.class);
        FirebaseMessagingException fcmEx = mock(FirebaseMessagingException.class);
        when(fcmEx.getMessagingErrorCode()).thenReturn(MessagingErrorCode.UNREGISTERED);
        when(firebaseMessaging.send(any(Message.class))).thenThrow(fcmEx);

        try (MockedStatic<FirebaseMessaging> mocked = mockStatic(FirebaseMessaging.class)) {
            mocked.when(FirebaseMessaging::getInstance).thenReturn(firebaseMessaging);

            String result = userNotificationService.sendNotification(dto);

            assertThat(result).isEqualTo("알림 전송에 실패했습니다");
            verify(clearTokenService).invalidToken("tok-unreg");
        }
    }
}
