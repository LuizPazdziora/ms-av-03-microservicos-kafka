package aula.microservicos.ticket.service;

// Mensagem enviada para as filas chamado-tecnico / chamado-financeiro:
// somente id do chamado, nome do cliente e descrição do problema
public record ChamadoMensagem(Long id, String nomeCliente, String descricao) {
}
