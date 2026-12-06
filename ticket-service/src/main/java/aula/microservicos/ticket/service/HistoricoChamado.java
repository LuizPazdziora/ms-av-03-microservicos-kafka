package aula.microservicos.ticket.service;

import java.time.LocalDateTime;

import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

@Schema(name = "HistoricoChamado", description = "Evento registrado na vida de um chamado")
@Entity
@Table(name = "TAB_HISTORICO_CHAMADO")
public class HistoricoChamado {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    @Column(name = "ID_HISTORICO")
    public Long id;

    @Schema(description = "Id do chamado", example = "1")
    public Long idChamado;

    @Schema(description = "Data e hora do evento")
    public LocalDateTime dataHora;

    @Schema(description = "Descrição do evento", example = "Chamado encaminhado para a fila chamado-tecnico")
    @Column(length = 500)
    public String evento;

}
