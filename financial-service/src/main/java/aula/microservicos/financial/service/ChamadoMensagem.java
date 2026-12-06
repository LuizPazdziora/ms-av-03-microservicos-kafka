package aula.microservicos.financial.service;

// Mensagem recebida da fila chamado-financeiro (publicada pelo ticket-service)
public record ChamadoMensagem(Long id, String nomeCliente, String descricao) {
}
