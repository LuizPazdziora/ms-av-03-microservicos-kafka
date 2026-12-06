package aula.microservicos.technical.service;

import org.springframework.data.repository.CrudRepository;

public interface ChamadoTecnicoRepository extends CrudRepository<ChamadoTecnico, Long> {

    // chamados que precisam de visita técnica (filtro opcional da listagem)
    public Iterable<ChamadoTecnico> findByNecessitaVisita(Boolean necessitaVisita);

}
