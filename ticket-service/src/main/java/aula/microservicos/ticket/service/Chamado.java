package aula.microservicos.ticket.service;

import java.time.LocalDateTime;

import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import jakarta.validation.constraints.Email;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;

@Schema(name = "Chamado", description = "Chamado aberto por um cliente da operadora")
@Entity
@Table(name = "TAB_CHAMADO")
public class Chamado {

    @Schema(description = "Identificador único do chamado", accessMode = Schema.AccessMode.READ_ONLY, example = "1")
    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    @Column(name = "ID_CHAMADO")
    public Long id;

    @Schema(description = "Nome do solicitante", example = "Maria da Silva")
    @NotBlank(message = "O nome do cliente é obrigatório")
    @Size(max = 100, message = "O nome do cliente deve ter no máximo 100 caracteres")
    public String nomeCliente;

    @Schema(description = "E-mail de contato", example = "maria@email.com")
    @NotBlank(message = "O e-mail é obrigatório")
    @Email(message = "E-mail inválido")
    public String email;

    @Schema(description = "Telefone de contato", example = "(11) 99999-0000")
    @NotBlank(message = "O telefone é obrigatório")
    @Size(max = 20, message = "O telefone deve ter no máximo 20 caracteres")
    public String telefone;

    @Schema(description = "Categoria do chamado: TECNICO ou FINANCEIRO", example = "TECNICO")
    @NotNull(message = "A categoria é obrigatória (TECNICO ou FINANCEIRO)")
    @Enumerated(EnumType.STRING)
    public Categoria categoria;

    @Schema(description = "Descrição do problema", example = "Internet caindo várias vezes ao dia")
    @NotBlank(message = "A descrição do problema é obrigatória")
    @Size(max = 1000, message = "A descrição deve ter no máximo 1000 caracteres")
    @Column(length = 1000)
    public String descricao;

    @Schema(description = "Status do chamado: ABERTO ou FECHADO", accessMode = Schema.AccessMode.READ_ONLY)
    @Enumerated(EnumType.STRING)
    public StatusChamado status;

    @Schema(description = "Data de abertura", accessMode = Schema.AccessMode.READ_ONLY)
    public LocalDateTime dataAbertura;

}
