package io.kafka.retry.controller;

import io.kafka.retry.dto.MensagemKafka;
import lombok.RequiredArgsConstructor;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.time.LocalDateTime;

@RestController
@RequiredArgsConstructor
public class KafkaProducerController {

    private final KafkaTemplate<String, MensagemKafka> kafkaTemplate;

    public static final String TOPICO_PRINCIPAL = "meu-topico-principal";

    @PostMapping("/enviar")
    public String enviarMensagem(@RequestParam String mensagem) {

        var novaMensagem = new MensagemKafka(
                mensagem,
                LocalDateTime.now(),
                null, // Será preenchido pelo consumer
                null  // Será preenchido pelo consumer
        );

        try {
            kafkaTemplate.send(TOPICO_PRINCIPAL, novaMensagem);
            return "Mensagem enviada: " + novaMensagem;
        } catch (Exception e) {
            return "Erro ao enviar: " + e.getMessage();
        }
    }

}

// curl -X POST "http://localhost:8080/enviar?mensagem=OlaMundo"