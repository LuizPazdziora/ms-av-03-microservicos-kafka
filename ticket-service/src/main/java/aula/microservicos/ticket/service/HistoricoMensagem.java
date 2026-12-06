package aula.microservicos.ticket.service;

// Mensagem recebida da fila chamado-historico, publicada pelos setores técnico e financeiro
public record HistoricoMensagem(Long idChamado, String setor, String descricao) {
}
