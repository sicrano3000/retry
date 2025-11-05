package io.kafka.retry.service;

import io.kafka.retry.controller.KafkaProducerController;
import io.kafka.retry.dto.MensagemKafka;
import io.kafka.retry.exception.SimulacaoFalhaException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.DltHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.kafka.retrytopic.TopicSuffixingStrategy;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.retry.annotation.Backoff;
import org.springframework.stereotype.Service;

@Service
public class KafkaConsumerService {

    private static final Logger log = LoggerFactory.getLogger(KafkaConsumerService.class);

    @RetryableTopic(
            attempts = "4",
            backoff = @Backoff(delay = 1000, multiplier = 2.0),
            include = { SimulacaoFalhaException.class },
            autoCreateTopics = "true",
            topicSuffixingStrategy = TopicSuffixingStrategy.SUFFIX_WITH_INDEX_VALUE
    )
    @KafkaListener(topics = KafkaProducerController.TOPICO_PRINCIPAL)
    public void consumirMensagem(
            MensagemKafka mensagem,
            @Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
            @Header(name = KafkaHeaders.DELIVERY_ATTEMPT, required = false) Integer attempt) {
        var attemptCount = (attempt != null) ? attempt : 1;
        var mensagemAtualizada = new MensagemKafka(
                mensagem.msgEnviada(),
                mensagem.dataEnvio(),
                attemptCount,
                topic
        );

        log.info("CONSUMIDOR: Recebido para processar: {}", mensagemAtualizada);

        if (mensagemAtualizada.msgEnviada().toLowerCase().contains("falha")) {
            log.warn("(!) FALHA SIMULADA! Mensagem: '{}'. Iniciando processo de retry...",
                    mensagemAtualizada.msgEnviada());

            throw new SimulacaoFalhaException("Erro proposital ao processar: " +
                    mensagemAtualizada.msgEnviada());
        }

        log.info("SUCESSO: Mensagem processada: {}", mensagemAtualizada);
    }

    @DltHandler
    public void consumirMensagemDlt(
            MensagemKafka mensagem,
            @Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
            @Header(KafkaHeaders.EXCEPTION_MESSAGE) String erro,
            @Header(name = KafkaHeaders.DELIVERY_ATTEMPT, required = false) Integer attempt) {
        var attemptCount = (attempt != null) ? attempt : -1;
        var mensagemDlt = new MensagemKafka(
                mensagem.msgEnviada(),
                mensagem.dataEnvio(),
                attemptCount,
                topic
        );

        log.error("(!) DLT: Mensagem recebida no DLT após esgotar retries: {}", mensagemDlt);
        log.error("(!) DLT: Causa da falha: {}", erro);
    }

}