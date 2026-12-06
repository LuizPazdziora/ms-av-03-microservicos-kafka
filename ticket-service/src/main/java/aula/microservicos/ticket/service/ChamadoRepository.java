package aula.microservicos.ticket.service;

import org.springframework.data.repository.CrudRepository;

public interface ChamadoRepository extends CrudRepository<Chamado, Long> {

    // consultas derivadas usadas nos filtros da listagem
    public Iterable<Chamado> findByCategoria(Categoria categoria);

    public Iterable<Chamado> findByStatus(StatusChamado status);

    public Iterable<Chamado> findByCategoriaAndStatus(Categoria categoria, StatusChamado status);

}
