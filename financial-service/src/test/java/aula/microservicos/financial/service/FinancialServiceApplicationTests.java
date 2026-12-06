package aula.microservicos.financial.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.hamcrest.Matchers.everyItem;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.nullValue;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.put;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.http.MediaType;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.test.web.servlet.MockMvc;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

@SpringBootTest(properties = {
		"KAFKA_BOOTSTRAP_SERVERS=${spring.embedded.kafka.brokers}",
		"spring.datasource.url=jdbc:h2:mem:financialdb-test;DB_CLOSE_DELAY=-1"
})
@AutoConfigureMockMvc
@EmbeddedKafka(partitions = 1, topics = { "chamado-financeiro", "chamado-historico" })
class FinancialServiceApplicationTests {

	private static final JsonMapper JSON = JsonMapper.builder().build();

	private static final AtomicLong IDS = new AtomicLong(1000);

	@Autowired
	private MockMvc mvc;

	@Autowired
	private EmbeddedKafkaBroker broker;

	@Autowired
	private ChamadoFinanceiroRepository repo;

	private KafkaTemplate<String, String> template;

	@BeforeEach
	void criarProdutor() {
		template = new KafkaTemplate<>(new DefaultKafkaProducerFactory<>(KafkaTestUtils.producerProps(broker),
				new StringSerializer(), new StringSerializer()));
	}

	// publica na fila exatamente o JSON que o ticket-service envia
	private long publicarChamado(String nome, String descricao) throws Exception {
		long id = IDS.incrementAndGet();
		template.send("chamado-financeiro", String.valueOf(id),
				"{\"id\": %d, \"nomeCliente\": \"%s\", \"descricao\": \"%s\"}".formatted(id, nome, descricao)).get();
		await().atMost(Duration.ofSeconds(15)).until(() -> repo.existsById(id));
		return id;
	}

	private List<JsonNode> historicoPublicado(long idChamado) {
		Map<String, Object> props = KafkaTestUtils.consumerProps(broker, "teste-" + UUID.randomUUID(), false);
		props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
		List<JsonNode> eventos = new ArrayList<>();
		try (Consumer<String, String> consumer = new DefaultKafkaConsumerFactory<>(props,
				new StringDeserializer(), new StringDeserializer()).createConsumer()) {
			broker.consumeFromAnEmbeddedTopic(consumer, "chamado-historico");
			for (ConsumerRecord<String, String> r : KafkaTestUtils.getRecords(consumer, Duration.ofSeconds(3))) {
				if (String.valueOf(idChamado).equals(r.key())) {
					eventos.add(JSON.readTree(r.value()));
				}
			}
		}
		return eventos;
	}

	private String atualizacaoJson(String formaPagamento, String dataPagamento) {
		return """
				{
				  "numeroFatura": "FAT-2026-000123",
				  "valorFatura": 129.90,
				  "dataVencimento": "2026-12-10",
				  "dataPagamento": %s,
				  "formaPagamento": "%s"
				}
				""".formatted(dataPagamento == null ? "null" : "\"" + dataPagamento + "\"", formaPagamento);
	}

	@Test
	void mensagemDaFilaEhPersistidaSomenteComOsTresPrimeirosAtributos() throws Exception {
		long id = publicarChamado("Joao Pereira", "Fatura cobrada em duplicidade");

		mvc.perform(get("/api/chamados/financeiro/{id}", id))
				.andExpect(status().isOk())
				.andExpect(jsonPath("$.id", is((int) id)))
				.andExpect(jsonPath("$.nomeCliente", is("Joao Pereira")))
				.andExpect(jsonPath("$.descricao", is("Fatura cobrada em duplicidade")))
				.andExpect(jsonPath("$.numeroFatura", nullValue()))
				.andExpect(jsonPath("$.valorFatura", nullValue()))
				.andExpect(jsonPath("$.formaPagamento", nullValue()));

		// devolve o andamento para o ticket-service (extensão)
		await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> assertThat(historicoPublicado(id))
				.anySatisfy(e -> {
					assertThat(e.get("setor").asString()).isEqualTo("FINANCEIRO");
					assertThat(e.get("descricao").asString()).contains("encaminhado para a equipe financeira");
				}));
	}

	@Test
	void putPreencheOsDadosDaFaturaSemAlterarOsDadosDaFila() throws Exception {
		long id = publicarChamado("Ana Souza", "Pagamento nao reconhecido");

		String corpo = atualizacaoJson("PIX", "2026-12-08")
				.replace("{", "{ \"nomeCliente\": \"Outro Nome\", \"descricao\": \"alterada\",");

		mvc.perform(put("/api/chamados/financeiro/{id}", id)
				.contentType(MediaType.APPLICATION_JSON)
				.content(corpo))
				.andExpect(status().isOk())
				.andExpect(jsonPath("$.nomeCliente", is("Ana Souza")))
				.andExpect(jsonPath("$.descricao", is("Pagamento nao reconhecido")))
				.andExpect(jsonPath("$.numeroFatura", is("FAT-2026-000123")))
				.andExpect(jsonPath("$.valorFatura", is(129.90)))
				.andExpect(jsonPath("$.dataVencimento", is("2026-12-10")))
				.andExpect(jsonPath("$.dataPagamento", is("2026-12-08")))
				.andExpect(jsonPath("$.formaPagamento", is("PIX")));

		await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> assertThat(historicoPublicado(id))
				.anySatisfy(e -> assertThat(e.get("descricao").asString())
						.isEqualTo("Dados da fatura atualizados - pagamento registrado em 2026-12-08")));
	}

	@Test
	void mensagemDuplicadaNaoSobrescreveDadosPreenchidos() throws Exception {
		long id = publicarChamado("Carlos Lima", "Segunda via de boleto");

		mvc.perform(put("/api/chamados/financeiro/{id}", id)
				.contentType(MediaType.APPLICATION_JSON)
				.content(atualizacaoJson("BOLETO", null)))
				.andExpect(status().isOk());

		template.send("chamado-financeiro", String.valueOf(id),
				"{\"id\": %d, \"nomeCliente\": \"Carlos Lima\", \"descricao\": \"Segunda via de boleto\"}".formatted(id)).get();
		publicarChamado("Marcador", "processado depois da duplicada");

		assertThat(repo.findById(id).orElseThrow().formaPagamento).isEqualTo(FormaPagamento.BOLETO);
	}

	@Test
	void mensagemInvalidaNaFilaNaoTravaOConsumidor() throws Exception {
		template.send("chamado-financeiro", "x", "isto nao e json").get();
		long id = publicarChamado("Depois do Erro", "Consumidor continua funcionando");
		assertThat(repo.existsById(id)).isTrue();
	}

	@Test
	void listaEFiltraChamadosFinanceiros() throws Exception {
		long comFatura = publicarChamado("Com Fatura", "Contestacao de cobranca");
		long semFatura = publicarChamado("Sem Fatura", "Duvida");

		mvc.perform(put("/api/chamados/financeiro/{id}", comFatura)
				.contentType(MediaType.APPLICATION_JSON).content(atualizacaoJson("CARTAO", null)))
				.andExpect(status().isOk());

		mvc.perform(get("/api/chamados/financeiro"))
				.andExpect(status().isOk())
				.andExpect(jsonPath("$[*].id", hasItem((int) comFatura)))
				.andExpect(jsonPath("$[*].id", hasItem((int) semFatura)));

		mvc.perform(get("/api/chamados/financeiro").param("numeroFatura", "FAT-2026-000123"))
				.andExpect(status().isOk())
				.andExpect(jsonPath("$[*].numeroFatura", everyItem(is("FAT-2026-000123"))))
				.andExpect(jsonPath("$[*].id", hasItem((int) comFatura)));
	}

	@Test
	void errosRetornam404E400() throws Exception {
		mvc.perform(get("/api/chamados/financeiro/{id}", 999999))
				.andExpect(status().isNotFound());

		mvc.perform(put("/api/chamados/financeiro/{id}", 999999)
				.contentType(MediaType.APPLICATION_JSON).content(atualizacaoJson("PIX", null)))
				.andExpect(status().isNotFound());

		long id = publicarChamado("Validacao", "Teste de validacao");

		mvc.perform(put("/api/chamados/financeiro/{id}", id)
				.contentType(MediaType.APPLICATION_JSON).content(atualizacaoJson("CHEQUE", null)))
				.andExpect(status().isBadRequest());

		mvc.perform(put("/api/chamados/financeiro/{id}", id)
				.contentType(MediaType.APPLICATION_JSON).content(atualizacaoJson("PIX", "08/12/2026")))
				.andExpect(status().isBadRequest());

		mvc.perform(put("/api/chamados/financeiro/{id}", id)
				.contentType(MediaType.APPLICATION_JSON)
				.content(atualizacaoJson("PIX", null).replace("129.90", "-10")))
				.andExpect(status().isBadRequest())
				.andExpect(jsonPath("$.valorFatura", is("O valor da fatura não pode ser negativo")));
	}

}
