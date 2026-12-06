package aula.microservicos.financial.service;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

// Extensão: informa o ticket-service sobre o andamento do chamado (fila chamado-historico)
@Service
public class HistoricoKafkaProducer {

    private static final Logger log = LoggerFactory.getLogger(HistoricoKafkaProducer.class);

    private static final String SETOR = "FINANCEIRO";

    @Value("${topic.name.historico}")
    private String topicName;

    private final KafkaTemplate<String, HistoricoMensagem> kafkaTemplate;

    public HistoricoKafkaProducer(KafkaTemplate<String, HistoricoMensagem> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    public void send(Long idChamado, String descricao) {

        HistoricoMensagem mensagem = new HistoricoMensagem(idChamado, SETOR, descricao);

        kafkaTemplate.send(topicName, String.valueOf(idChamado), mensagem)
                .whenComplete((result, exception) -> {

                    if (exception != null) {
                        log.error("Erro ao enviar histórico do chamado {}", idChamado, exception);
                    } else {
                        log.info("Histórico enviado: {}", mensagem);
                    }
                });
    }
}
