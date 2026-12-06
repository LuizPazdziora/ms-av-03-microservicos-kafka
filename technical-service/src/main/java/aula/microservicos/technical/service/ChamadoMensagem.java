package aula.microservicos.technical.service;

// Mensagem recebida da fila chamado-tecnico (publicada pelo ticket-service)
public record ChamadoMensagem(Long id, String nomeCliente, String descricao) {
}
