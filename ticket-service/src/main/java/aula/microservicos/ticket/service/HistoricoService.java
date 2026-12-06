package aula.microservicos.ticket.service;

import java.time.LocalDateTime;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

@Service
public class HistoricoService {

    private static final Logger log = LoggerFactory.getLogger(HistoricoService.class);

    private final HistoricoRepository repo;

    public HistoricoService(HistoricoRepository repo) {
        this.repo = repo;
    }

    public HistoricoChamado registrar(Long idChamado, String evento) {
        log.info("Chamado {} - {}", idChamado, evento);
        HistoricoChamado historico = new HistoricoChamado();
        historico.idChamado = idChamado;
        historico.evento = evento;
        historico.dataHora = LocalDateTime.now();
        return repo.save(historico);
    }

    public Iterable<HistoricoChamado> consultar(Long idChamado) {
        return repo.findByIdChamadoOrderByIdAsc(idChamado);
    }
}
