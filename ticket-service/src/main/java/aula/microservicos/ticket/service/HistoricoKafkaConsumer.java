package aula.microservicos.ticket.service;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

// Extensão: os setores técnico e financeiro devolvem eventos pela fila chamado-historico,
// e o ticket-service registra esses eventos no histórico do chamado
@Service
public class HistoricoKafkaConsumer {

    private static final Logger log = LoggerFactory.getLogger(HistoricoKafkaConsumer.class);

    private final ChamadoRepository chamados;

    private final HistoricoService historico;

    public HistoricoKafkaConsumer(ChamadoRepository chamados, HistoricoService historico) {
        this.chamados = chamados;
        this.historico = historico;
    }

    @KafkaListener(topics = "${topic.name.historico}")
    public void consume(HistoricoMensagem mensagem) {

        if (mensagem == null || mensagem.idChamado() == null) {
            log.warn("Mensagem de histórico inválida ignorada: {}", mensagem);
            return;
        }

        if (!chamados.existsById(mensagem.idChamado())) {
            log.warn("Histórico recebido para chamado inexistente: {}", mensagem);
            return;
        }

        historico.registrar(mensagem.idChamado(), "[" + mensagem.setor() + "] " + mensagem.descricao());
    }
}
