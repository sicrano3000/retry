package io.kafka.retry.dto;

import java.time.LocalDateTime;

public record MensagemKafka(
    String msgEnviada,
    LocalDateTime dataEnvio,
    Integer qtdRetry,
    String topicName
) {}
