package aula.microservicos.financial.service;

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

@OpenAPIDefinition(info = @Info(title = "MS 3 - Atendimento Financeiro (financial-service)", version = "1.0"))
@RestController
@RequestMapping("/api/chamados/financeiro")
public class ChamadoFinanceiroController {

    private final ChamadoFinanceiroRepository repo;

    private final HistoricoKafkaProducer historico;

    // Injeção de dependência
    public ChamadoFinanceiroController(ChamadoFinanceiroRepository repo, HistoricoKafkaProducer historico) {
        this.repo = repo;
        this.historico = historico;
    }

    // PUT - http://localhost:8083/api/chamados/financeiro/2
    @Operation(summary = "Atualizar os dados do chamado",
            description = "Preenche os dados da fatura. id, nomeCliente e descricao vêm da fila e não são alterados", tags = { "chamados financeiros" })
    @ApiResponses(value = {
            @ApiResponse(responseCode = "200", description = "Chamado atualizado", content = {
                    @Content(mediaType = "application/json", schema = @Schema(implementation = ChamadoFinanceiro.class)) }),
            @ApiResponse(responseCode = "400", description = "Dados inválidos", content = @Content),
            @ApiResponse(responseCode = "404", description = "Chamado não localizado", content = @Content) })
    @PutMapping("{id}")
    public ResponseEntity<ChamadoFinanceiro> atualizar(@PathVariable Long id, @Valid @RequestBody ChamadoFinanceiro dados) {

        ChamadoFinanceiro chamado = repo.findById(id).orElseThrow(ChamadoInexistenteException::new);

        chamado.numeroFatura = dados.numeroFatura;
        chamado.valorFatura = dados.valorFatura;
        chamado.dataVencimento = dados.dataVencimento;
        chamado.dataPagamento = dados.dataPagamento;
        chamado.formaPagamento = dados.formaPagamento;
        repo.save(chamado);

        String evento = "Dados da fatura atualizados";
        if (chamado.dataPagamento != null) {
            evento += " - pagamento registrado em " + chamado.dataPagamento;
        }
        historico.send(id, evento);

        return new ResponseEntity<ChamadoFinanceiro>(chamado, HttpStatus.OK);
    }

    // GET - http://localhost:8083/api/chamados/financeiro/2
    @Operation(summary = "Consultar chamado financeiro", tags = { "chamados financeiros" })
    @ApiResponses(value = {
            @ApiResponse(responseCode = "200", description = "Encontrou o chamado", content = {
                    @Content(mediaType = "application/json", schema = @Schema(implementation = ChamadoFinanceiro.class)) }),
            @ApiResponse(responseCode = "404", description = "Chamado não localizado", content = @Content) })
    @GetMapping("{id}")
    public ResponseEntity<ChamadoFinanceiro> consultar(@PathVariable Long id) {

        Optional<ChamadoFinanceiro> resultado = this.repo.findById(id);

        if (resultado.isPresent()) {
            return new ResponseEntity<ChamadoFinanceiro>(resultado.get(), HttpStatus.OK);
        } else {
            throw new ChamadoInexistenteException();
        }
    }

    // GET - http://localhost:8083/api/chamados/financeiro?numeroFatura=FAT-123 (filtro opcional)
    @Operation(summary = "Listar chamados financeiros", tags = { "chamados financeiros" })
    @GetMapping
    public ResponseEntity<Iterable<ChamadoFinanceiro>> listar(@RequestParam(required = false) String numeroFatura) {

        Iterable<ChamadoFinanceiro> chamados = (numeroFatura == null)
                ? repo.findAll()
                : repo.findByNumeroFatura(numeroFatura);
        return new ResponseEntity<Iterable<ChamadoFinanceiro>>(chamados, HttpStatus.OK);
    }

}
