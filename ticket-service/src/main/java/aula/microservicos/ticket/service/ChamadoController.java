package aula.microservicos.ticket.service;

import java.net.URI;
import java.time.LocalDateTime;
import java.util.Optional;

import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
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

@OpenAPIDefinition(info = @Info(title = "MS 1 - Atendimento e Triagem (ticket-service)", version = "1.0"))
@RestController
@RequestMapping("/api/chamados")
public class ChamadoController {

    private final ChamadoRepository repo;

    private final HistoricoService historico;

    private final ChamadoKafkaProducer producer;

    // Injeção de dependência
    public ChamadoController(ChamadoRepository repo, HistoricoService historico, ChamadoKafkaProducer producer) {
        this.repo = repo;
        this.historico = historico;
        this.producer = producer;
    }

    // POST - http://localhost:8081/api/chamados
    @Operation(summary = "Abrir chamado", description = "Registra o chamado e o encaminha para a fila Kafka da categoria", tags = { "chamados" })
    @ApiResponses(value = {
            @ApiResponse(responseCode = "201", description = "Chamado aberto", content = {
                    @Content(mediaType = "application/json", schema = @Schema(implementation = Chamado.class)) }),
            @ApiResponse(responseCode = "400", description = "Dados inválidos", content = @Content) })
    @PostMapping
    public ResponseEntity<Chamado> abrir(@Valid @RequestBody Chamado chamado) {

        // campos controlados pelo sistema
        chamado.id = null;
        chamado.status = StatusChamado.ABERTO;
        chamado.dataAbertura = LocalDateTime.now();

        Chamado novo = repo.save(chamado);
        historico.registrar(novo.id, "Chamado aberto - categoria " + novo.categoria);

        // triagem: encaminha para a fila conforme a categoria
        producer.send(novo);

        return ResponseEntity.created(URI.create("/api/chamados/" + novo.id)).body(novo);
    }

    // GET - http://localhost:8081/api/chamados/1
    @Operation(summary = "Consultar chamado", tags = { "chamados" })
    @ApiResponses(value = {
            @ApiResponse(responseCode = "200", description = "Encontrou o chamado", content = {
                    @Content(mediaType = "application/json", schema = @Schema(implementation = Chamado.class)) }),
            @ApiResponse(responseCode = "404", description = "Chamado não localizado", content = @Content) })
    @GetMapping("{id}")
    public ResponseEntity<Chamado> consultar(@PathVariable Long id) {

        Optional<Chamado> resultado = this.repo.findById(id);

        if (resultado.isPresent()) {
            return new ResponseEntity<Chamado>(resultado.get(), HttpStatus.OK);
        } else {
            throw new ChamadoInexistenteException();
        }
    }

    // GET - http://localhost:8081/api/chamados?categoria=TECNICO&status=ABERTO (filtros opcionais)
    @Operation(summary = "Listar chamados", description = "Lista os chamados, com filtros opcionais por categoria e status", tags = { "chamados" })
    @GetMapping
    public ResponseEntity<Iterable<Chamado>> listar(
            @RequestParam(required = false) Categoria categoria,
            @RequestParam(required = false) StatusChamado status) {

        Iterable<Chamado> chamados;
        if (categoria != null && status != null) {
            chamados = repo.findByCategoriaAndStatus(categoria, status);
        } else if (categoria != null) {
            chamados = repo.findByCategoria(categoria);
        } else if (status != null) {
            chamados = repo.findByStatus(status);
        } else {
            chamados = repo.findAll();
        }
        return new ResponseEntity<Iterable<Chamado>>(chamados, HttpStatus.OK);
    }

    // GET - http://localhost:8081/api/chamados/1/historico
    @Operation(summary = "Consultar histórico", description = "Eventos do chamado em ordem cronológica", tags = { "chamados" })
    @ApiResponses(value = {
            @ApiResponse(responseCode = "200", description = "Histórico do chamado"),
            @ApiResponse(responseCode = "404", description = "Chamado não localizado", content = @Content) })
    @GetMapping("{id}/historico")
    public ResponseEntity<Iterable<HistoricoChamado>> consultarHistorico(@PathVariable Long id) {

        if (!repo.existsById(id)) {
            throw new ChamadoInexistenteException();
        }
        return new ResponseEntity<Iterable<HistoricoChamado>>(historico.consultar(id), HttpStatus.OK);
    }

    // Extensão - PUT http://localhost:8081/api/chamados/1/fechar
    @Operation(summary = "Fechar chamado (extensão)", description = "Altera o status do chamado para FECHADO", tags = { "chamados" })
    @ApiResponses(value = {
            @ApiResponse(responseCode = "200", description = "Chamado fechado"),
            @ApiResponse(responseCode = "404", description = "Chamado não localizado", content = @Content) })
    @PutMapping("{id}/fechar")
    public ResponseEntity<Chamado> fechar(@PathVariable Long id) {

        Chamado chamado = repo.findById(id).orElseThrow(ChamadoInexistenteException::new);

        if (chamado.status != StatusChamado.FECHADO) {
            chamado.status = StatusChamado.FECHADO;
            repo.save(chamado);
            historico.registrar(id, "Chamado fechado");
        }
        return new ResponseEntity<Chamado>(chamado, HttpStatus.OK);
    }

}
