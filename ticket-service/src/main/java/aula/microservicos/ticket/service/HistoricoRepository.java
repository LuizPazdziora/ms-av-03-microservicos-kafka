package aula.microservicos.ticket.service;

import org.springframework.data.repository.CrudRepository;

public interface HistoricoRepository extends CrudRepository<HistoricoChamado, Long> {

    // histórico de um chamado em ordem cronológica
    public Iterable<HistoricoChamado> findByIdChamadoOrderByIdAsc(Long idChamado);

}
