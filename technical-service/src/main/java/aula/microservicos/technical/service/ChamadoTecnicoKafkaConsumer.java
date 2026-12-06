package aula.microservicos.technical.service;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

@Service
public class ChamadoTecnicoKafkaConsumer {

    private static final Logger log = LoggerFactory.getLogger(ChamadoTecnicoKafkaConsumer.class);

    private final ChamadoTecnicoRepository repo;

    private final HistoricoKafkaProducer historico;

    public ChamadoTecnicoKafkaConsumer(ChamadoTecnicoRepository repo, HistoricoKafkaProducer historico) {
        this.repo = repo;
        this.historico = historico;
    }

    @KafkaListener(topics = "${topic.name.tecnico}")
    public void consume(ChamadoMensagem mensagem) {

        log.info("Chamado técnico recebido: {}", mensagem);

        if (mensagem == null || mensagem.id() == null) {
            log.warn("Mensagem inválida ignorada: {}", mensagem);
            return;
        }

        // a mesma mensagem pode ser entregue mais de uma vez: não sobrescreve dados já preenchidos
        if (repo.existsById(mensagem.id())) {
            log.warn("Chamado {} já registrado - mensagem duplicada ignorada", mensagem.id());
            return;
        }

        // somente os três primeiros atributos são preenchidos agora
        ChamadoTecnico chamado = new ChamadoTecnico();
        chamado.id = mensagem.id();
        chamado.nomeCliente = mensagem.nomeCliente();
        chamado.descricao = mensagem.descricao();
        repo.save(chamado);

        // simulação do encaminhamento para a equipe técnica (sem sistema de ordens de serviço)
        log.info(">>> [SIMULAÇÃO] Chamado {} de {} encaminhado para a equipe técnica: {}",
                chamado.id, chamado.nomeCliente, chamado.descricao);

        historico.send(chamado.id, "Chamado recebido pelo atendimento técnico e encaminhado para a equipe técnica");
    }
}
