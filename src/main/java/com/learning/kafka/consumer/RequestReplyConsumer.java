package com.learning.kafka.consumer;

import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.messaging.handler.annotation.SendTo;
import org.springframework.stereotype.Component;

/**
 * Server side of the request-reply pattern.
 *
 * <p>{@code @SendTo} tells the container where to publish the return value. The original record's
 * correlation header is preserved automatically so the {@code ReplyingKafkaTemplate} on the
 * other side can match the response to the original future.
 */
@Component
@Slf4j
public class RequestReplyConsumer {

    @KafkaListener(
            topics = "${app.kafka.topics.reply-request}",
            groupId = "reply-server-group",
            containerFactory = "replyListenerContainerFactory"
    )
    @SendTo                                  // sends to the topic in KafkaHeaders.REPLY_TOPIC (set by ReplyingKafkaTemplate)
    public String handle(String request) {
        log.info("[request-reply] handling: {}", request);
        return "PONG: " + request.toUpperCase();
    }
}
