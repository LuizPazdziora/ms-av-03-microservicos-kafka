package aula.microservicos.financial.service;

// Extensão: evento devolvido ao ticket-service pela fila chamado-historico
public record HistoricoMensagem(Long idChamado, String setor, String descricao) {
}
