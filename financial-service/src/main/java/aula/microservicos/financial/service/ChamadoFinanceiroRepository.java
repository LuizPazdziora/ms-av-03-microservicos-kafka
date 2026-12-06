package aula.microservicos.financial.service;

import org.springframework.data.repository.CrudRepository;

public interface ChamadoFinanceiroRepository extends CrudRepository<ChamadoFinanceiro, Long> {

    // chamados de uma fatura específica (filtro opcional da listagem)
    public Iterable<ChamadoFinanceiro> findByNumeroFatura(String numeroFatura);

}
