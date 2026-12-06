package aula.microservicos.technical.service;

import java.util.Optional;

import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import io.swagger.v3.oas.annotations.OpenAPIDefinition;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.info.Info;
import io.swagger.v3.oas.annotations.media.Content;
import io.swagger.v3.oas.annotations.media.Schema;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import io.swagger.v3.oas.annotations.responses.ApiResponses;
import jakarta.validation.Valid;

@OpenAPIDefinition(info = @Info(title = "MS 2 - Atendimento Técnico (technical-service)", version = "1.0"))
@RestController
@RequestMapping("/api/chamados/tecnico")
public class ChamadoTecnicoController {

    private final ChamadoTecnicoRepository repo;

    private final HistoricoKafkaProducer historico;

    // Injeção de dependência
    public ChamadoTecnicoController(ChamadoTecnicoRepository repo, HistoricoKafkaProducer historico) {
        this.repo = repo;
        this.historico = historico;
    }

    // PUT - http://localhost:8082/api/chamados/tecnico/1
    @Operation(summary = "Atualizar os dados do chamado",
            description = "Preenche os dados técnicos. id, nomeCliente e descricao vêm da fila e não são alterados", tags = { "chamados técnicos" })
    @ApiResponses(value = {
            @ApiResponse(responseCode = "200", description = "Chamado atualizado", content = {
                    @Content(mediaType = "application/json", schema = @Schema(implementation = ChamadoTecnico.class)) }),
            @ApiResponse(responseCode = "400", description = "Dados inválidos", content = @Content),
            @ApiResponse(responseCode = "404", description = "Chamado não localizado", content = @Content) })
    @PutMapping("{id}")
    public ResponseEntity<ChamadoTecnico> atualizar(@PathVariable Long id, @Valid @RequestBody ChamadoTecnico dados) {

        ChamadoTecnico chamado = repo.findById(id).orElseThrow(ChamadoInexistenteException::new);

        chamado.tipoConexao = dados.tipoConexao;
        chamado.velocidadeContratada = dados.velocidadeContratada;
        chamado.velocidadeInformada = dados.velocidadeInformada;
        chamado.possuiSinal = dados.possuiSinal;
        chamado.enderecoInstalacao = dados.enderecoInstalacao;
        chamado.necessitaVisita = dados.necessitaVisita;
        repo.save(chamado);

        String evento = "Dados técnicos atualizados";
        if (Boolean.TRUE.equals(chamado.necessitaVisita)) {
            evento += " - visita técnica necessária";
        }
        historico.send(id, evento);

        return new ResponseEntity<ChamadoTecnico>(chamado, HttpStatus.OK);
    }

    // GET - http://localhost:8082/api/chamados/tecnico/1
    @Operation(summary = "Consultar chamado técnico", tags = { "chamados técnicos" })
    @ApiResponses(value = {
            @ApiResponse(responseCode = "200", description = "Encontrou o chamado", content = {
                    @Content(mediaType = "application/json", schema = @Schema(implementation = ChamadoTecnico.class)) }),
            @ApiResponse(responseCode = "404", description = "Chamado não localizado", content = @Content) })
    @GetMapping("{id}")
    public ResponseEntity<ChamadoTecnico> consultar(@PathVariable Long id) {

        Optional<ChamadoTecnico> resultado = this.repo.findById(id);

        if (resultado.isPresent()) {
            return new ResponseEntity<ChamadoTecnico>(resultado.get(), HttpStatus.OK);
        } else {
            throw new ChamadoInexistenteException();
        }
    }

    // GET - http://localhost:8082/api/chamados/tecnico?necessitaVisita=true (filtro opcional)
    @Operation(summary = "Listar chamados técnicos", tags = { "chamados técnicos" })
    @GetMapping
    public ResponseEntity<Iterable<ChamadoTecnico>> listar(@RequestParam(required = false) Boolean necessitaVisita) {

        Iterable<ChamadoTecnico> chamados = (necessitaVisita == null)
                ? repo.findAll()
                : repo.findByNecessitaVisita(necessitaVisita);
        return new ResponseEntity<Iterable<ChamadoTecnico>>(chamados, HttpStatus.OK);
    }

}
