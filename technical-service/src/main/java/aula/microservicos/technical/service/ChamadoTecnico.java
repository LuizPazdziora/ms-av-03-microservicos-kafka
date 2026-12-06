package aula.microservicos.technical.service;

import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import jakarta.validation.constraints.PositiveOrZero;
import jakarta.validation.constraints.Size;

@Schema(name = "ChamadoTecnico", description = "Chamado técnico recebido pela fila chamado-tecnico")
@Entity
@Table(name = "TAB_CHAMADO_TECNICO")
public class ChamadoTecnico {

    // os três primeiros atributos vêm da mensagem da fila (o id é o mesmo do ticket-service)
    @Schema(description = "Identificador único do chamado (mensagem criada na fila)", accessMode = Schema.AccessMode.READ_ONLY, example = "1")
    @Id
    @Column(name = "ID_CHAMADO")
    public Long id;

    @Schema(description = "Nome do solicitante (mensagem criada na fila)", accessMode = Schema.AccessMode.READ_ONLY)
    public String nomeCliente;

    @Schema(description = "Descrição do problema (mensagem criada na fila)", accessMode = Schema.AccessMode.READ_ONLY)
    @Column(length = 1000)
    public String descricao;

    // demais atributos: preenchidos posteriormente pelo PUT
    @Schema(description = "Tipo de conexão: FIBRA, RADIO ou CABO", example = "FIBRA")
    @Enumerated(EnumType.STRING)
    public TipoConexao tipoConexao;

    @Schema(description = "Velocidade contratada em Mbps", example = "500")
    @PositiveOrZero(message = "A velocidade contratada não pode ser negativa")
    public Double velocidadeContratada;

    @Schema(description = "Velocidade percebida pelo cliente em Mbps", example = "50")
    @PositiveOrZero(message = "A velocidade informada não pode ser negativa")
    public Double velocidadeInformada;

    @Schema(description = "Cliente informa se possui sinal", example = "true")
    public Boolean possuiSinal;

    @Schema(description = "Endereço de instalação", example = "Rua das Flores, 100 - São Paulo/SP")
    @Size(max = 200, message = "O endereço deve ter no máximo 200 caracteres")
    public String enderecoInstalacao;

    @Schema(description = "Indica necessidade de visita técnica", example = "true")
    public Boolean necessitaVisita;

}
