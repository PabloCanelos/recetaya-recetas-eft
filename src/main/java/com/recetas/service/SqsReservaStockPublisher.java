package com.recetas.service;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.model.SendMessageRequest;

@Service
public class SqsReservaStockPublisher implements ReservaStockPublisher {

    private final SqsClient sqsClient;

    @Value("${aws.sqs.reserva-url}")
    private String queueUrl;

    public SqsReservaStockPublisher(SqsClient sqsClient) {
        this.sqsClient = sqsClient;
    }

    @Override
    public String publicarReserva(String mensaje) {

        SendMessageRequest request = SendMessageRequest.builder()
                .queueUrl(queueUrl)
                .messageBody(mensaje)
                .build();

        return sqsClient.sendMessage(request).messageId();
    }
}
