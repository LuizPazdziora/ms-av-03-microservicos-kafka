package aula.microservicos.ticket.service;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

@Service
public class ChamadoKafkaProducer {

    private static final Logger log = LoggerFactory.getLogger(ChamadoKafkaProducer.class);

    @Value("${topic.name.tecnico}")
    private String topicoTecnico;

    @Value("${topic.name.financeiro}")
    private String topicoFinanceiro;

    private final KafkaTemplate<String, ChamadoMensagem> kafkaTemplate;

    private final HistoricoService historico;

    public ChamadoKafkaProducer(KafkaTemplate<String, ChamadoMensagem> kafkaTemplate, HistoricoService historico) {
        this.kafkaTemplate = kafkaTemplate;
        this.historico = historico;
    }

    // triagem: a categoria do chamado define a fila de destino
    public String topicoPara(Categoria categoria) {
        return switch (categoria) {
            case TECNICO -> topicoTecnico;
            case FINANCEIRO -> topicoFinanceiro;
        };
    }

    public void send(Chamado chamado) {

        String topico = topicoPara(chamado.categoria);
        ChamadoMensagem mensagem = new ChamadoMensagem(chamado.id, chamado.nomeCliente, chamado.descricao);

        // a chave é o id do chamado: mensagens do mesmo chamado ficam na mesma partição
        kafkaTemplate.send(topico, String.valueOf(chamado.id), mensagem)
                .whenComplete((result, exception) -> {

                    if (exception != null) {
                        log.error("Erro ao enviar chamado {} para a fila {}", chamado.id, topico, exception);
                        historico.registrar(chamado.id, "Falha ao encaminhar para a fila " + topico);
                    } else {
                        log.info("Mensagem enviada: {}", mensagem);
                        log.info("Tópico: {} | Partição: {} | Offset: {}",
                                result.getRecordMetadata().topic(),
                                result.getRecordMetadata().partition(),
                                result.getRecordMetadata().offset());
                        historico.registrar(chamado.id, "Chamado encaminhado para a fila " + topico);
                    }
                });
    }
}
