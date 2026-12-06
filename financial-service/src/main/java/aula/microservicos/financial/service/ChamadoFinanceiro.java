package aula.microservicos.financial.service;

import java.math.BigDecimal;
import java.time.LocalDate;

import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import jakarta.validation.constraints.PositiveOrZero;
import jakarta.validation.constraints.Size;

@Schema(name = "ChamadoFinanceiro", description = "Chamado financeiro recebido pela fila chamado-financeiro")
@Entity
@Table(name = "TAB_CHAMADO_FINANCEIRO")
public class ChamadoFinanceiro {

    // os três primeiros atributos vêm da mensagem da fila (o id é o mesmo do ticket-service)
    @Schema(description = "Identificador único do chamado (mensagem criada na fila)", accessMode = Schema.AccessMode.READ_ONLY, example = "2")
    @Id
    @Column(name = "ID_CHAMADO")
    public Long id;

    @Schema(description = "Nome do solicitante (mensagem criada na fila)", accessMode = Schema.AccessMode.READ_ONLY)
    public String nomeCliente;

    @Schema(description = "Descrição do problema (mensagem criada na fila)", accessMode = Schema.AccessMode.READ_ONLY)
    @Column(length = 1000)
    public String descricao;

    // demais atributos: preenchidos posteriormente pelo PUT
    @Schema(description = "Identificação da fatura", example = "FAT-2026-000123")
    @Size(max = 50, message = "O número da fatura deve ter no máximo 50 caracteres")
    public String numeroFatura;

    @Schema(description = "Valor da fatura", example = "129.90")
    @PositiveOrZero(message = "O valor da fatura não pode ser negativo")
    @Column(precision = 12, scale = 2)
    public BigDecimal valorFatura;

    @Schema(description = "Data de vencimento (AAAA-MM-DD)", example = "2026-12-10")
    public LocalDate dataVencimento;

    @Schema(description = "Data em que foi paga (AAAA-MM-DD)", example = "2026-12-08")
    public LocalDate dataPagamento;

    @Schema(description = "Forma de pagamento: PIX, BOLETO ou CARTAO", example = "PIX")
    @Enumerated(EnumType.STRING)
    public FormaPagamento formaPagamento;

}
