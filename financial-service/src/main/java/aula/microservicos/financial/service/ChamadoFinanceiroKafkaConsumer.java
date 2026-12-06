package aula.microservicos.financial.service;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

@Service
public class ChamadoFinanceiroKafkaConsumer {

    private static final Logger log = LoggerFactory.getLogger(ChamadoFinanceiroKafkaConsumer.class);

    private final ChamadoFinanceiroRepository repo;

    private final HistoricoKafkaProducer historico;

    public ChamadoFinanceiroKafkaConsumer(ChamadoFinanceiroRepository repo, HistoricoKafkaProducer historico) {
        this.repo = repo;
        this.historico = historico;
    }

    @KafkaListener(topics = "${topic.name.financeiro}")
    public void consume(ChamadoMensagem mensagem) {

        log.info("Chamado financeiro recebido: {}", mensagem);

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
        ChamadoFinanceiro chamado = new ChamadoFinanceiro();
        chamado.id = mensagem.id();
        chamado.nomeCliente = mensagem.nomeCliente();
        chamado.descricao = mensagem.descricao();
        repo.save(chamado);

        log.info(">>> [SIMULAÇÃO] Chamado {} de {} encaminhado para a equipe financeira: {}",
                chamado.id, chamado.nomeCliente, chamado.descricao);

        historico.send(chamado.id, "Chamado recebido pelo atendimento financeiro e encaminhado para a equipe financeira");
    }
}
