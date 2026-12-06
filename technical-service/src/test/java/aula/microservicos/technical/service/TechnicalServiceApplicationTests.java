package aula.microservicos.technical.service;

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
		"spring.datasource.url=jdbc:h2:mem:technicaldb-test;DB_CLOSE_DELAY=-1"
})
@AutoConfigureMockMvc
@EmbeddedKafka(partitions = 1, topics = { "chamado-tecnico", "chamado-historico" })
class TechnicalServiceApplicationTests {

	private static final JsonMapper JSON = JsonMapper.builder().build();

	private static final AtomicLong IDS = new AtomicLong(1000);

	@Autowired
	private MockMvc mvc;

	@Autowired
	private EmbeddedKafkaBroker broker;

	@Autowired
	private ChamadoTecnicoRepository repo;

	private KafkaTemplate<String, String> template;

	@BeforeEach
	void criarProdutor() {
		template = new KafkaTemplate<>(new DefaultKafkaProducerFactory<>(KafkaTestUtils.producerProps(broker),
				new StringSerializer(), new StringSerializer()));
	}

	// publica na fila exatamente o JSON que o ticket-service envia
	private long publicarChamado(String nome, String descricao) throws Exception {
		long id = IDS.incrementAndGet();
		template.send("chamado-tecnico", String.valueOf(id),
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

	private String atualizacaoJson(String tipoConexao, boolean necessitaVisita) {
		return """
				{
				  "tipoConexao": "%s",
				  "velocidadeContratada": 500,
				  "velocidadeInformada": 30.5,
				  "possuiSinal": true,
				  "enderecoInstalacao": "Rua das Flores, 100 - São Paulo/SP",
				  "necessitaVisita": %s
				}
				""".formatted(tipoConexao, necessitaVisita);
	}

	@Test
	void mensagemDaFilaEhPersistidaSomenteComOsTresPrimeirosAtributos() throws Exception {
		long id = publicarChamado("Joao Pereira", "Internet lenta a noite");

		mvc.perform(get("/api/chamados/tecnico/{id}", id))
				.andExpect(status().isOk())
				.andExpect(jsonPath("$.id", is((int) id)))
				.andExpect(jsonPath("$.nomeCliente", is("Joao Pereira")))
				.andExpect(jsonPath("$.descricao", is("Internet lenta a noite")))
				.andExpect(jsonPath("$.tipoConexao", nullValue()))
				.andExpect(jsonPath("$.velocidadeContratada", nullValue()))
				.andExpect(jsonPath("$.necessitaVisita", nullValue()));

		// devolve o andamento para o ticket-service (extensão)
		await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> assertThat(historicoPublicado(id))
				.anySatisfy(e -> {
					assertThat(e.get("setor").asString()).isEqualTo("TECNICO");
					assertThat(e.get("descricao").asString()).contains("encaminhado para a equipe técnica");
				}));
	}

	@Test
	void putPreencheOsDadosTecnicosSemAlterarOsDadosDaFila() throws Exception {
		long id = publicarChamado("Ana Souza", "Roteador sem sinal");

		String corpo = atualizacaoJson("FIBRA", true)
				.replace("{", "{ \"nomeCliente\": \"Outro Nome\", \"descricao\": \"alterada\",");

		mvc.perform(put("/api/chamados/tecnico/{id}", id)
				.contentType(MediaType.APPLICATION_JSON)
				.content(corpo))
				.andExpect(status().isOk())
				.andExpect(jsonPath("$.nomeCliente", is("Ana Souza")))
				.andExpect(jsonPath("$.descricao", is("Roteador sem sinal")))
				.andExpect(jsonPath("$.tipoConexao", is("FIBRA")))
				.andExpect(jsonPath("$.velocidadeContratada", is(500.0)))
				.andExpect(jsonPath("$.velocidadeInformada", is(30.5)))
				.andExpect(jsonPath("$.possuiSinal", is(true)))
				.andExpect(jsonPath("$.necessitaVisita", is(true)));

		mvc.perform(get("/api/chamados/tecnico/{id}", id))
				.andExpect(jsonPath("$.enderecoInstalacao", is("Rua das Flores, 100 - São Paulo/SP")));

		await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> assertThat(historicoPublicado(id))
				.anySatisfy(e -> assertThat(e.get("descricao").asString())
						.isEqualTo("Dados técnicos atualizados - visita técnica necessária")));
	}

	@Test
	void mensagemDuplicadaNaoSobrescreveDadosPreenchidos() throws Exception {
		long id = publicarChamado("Carlos Lima", "Instabilidade");

		mvc.perform(put("/api/chamados/tecnico/{id}", id)
				.contentType(MediaType.APPLICATION_JSON)
				.content(atualizacaoJson("RADIO", false)))
				.andExpect(status().isOk());

		// reentrega da mesma mensagem + uma mensagem nova para saber que a fila foi processada
		template.send("chamado-tecnico", String.valueOf(id),
				"{\"id\": %d, \"nomeCliente\": \"Carlos Lima\", \"descricao\": \"Instabilidade\"}".formatted(id)).get();
		publicarChamado("Marcador", "processado depois da duplicada");

		assertThat(repo.findById(id).orElseThrow().tipoConexao).isEqualTo(TipoConexao.RADIO);
	}

	@Test
	void mensagemInvalidaNaFilaNaoTravaOConsumidor() throws Exception {
		template.send("chamado-tecnico", "x", "isto nao e json").get();
		long id = publicarChamado("Depois do Erro", "Consumidor continua funcionando");
		assertThat(repo.existsById(id)).isTrue();
	}

	@Test
	void listaEFiltraChamadosTecnicos() throws Exception {
		long comVisita = publicarChamado("Com Visita", "Cabo rompido");
		long semVisita = publicarChamado("Sem Visita", "Lentidao");

		mvc.perform(put("/api/chamados/tecnico/{id}", comVisita)
				.contentType(MediaType.APPLICATION_JSON).content(atualizacaoJson("CABO", true)))
				.andExpect(status().isOk());

		mvc.perform(get("/api/chamados/tecnico"))
				.andExpect(status().isOk())
				.andExpect(jsonPath("$[*].id", hasItem((int) comVisita)))
				.andExpect(jsonPath("$[*].id", hasItem((int) semVisita)));

		mvc.perform(get("/api/chamados/tecnico").param("necessitaVisita", "true"))
				.andExpect(status().isOk())
				.andExpect(jsonPath("$[*].necessitaVisita", everyItem(is(true))))
				.andExpect(jsonPath("$[*].id", hasItem((int) comVisita)));
	}

	@Test
	void errosRetornam404E400() throws Exception {
		mvc.perform(get("/api/chamados/tecnico/{id}", 999999))
				.andExpect(status().isNotFound());

		mvc.perform(put("/api/chamados/tecnico/{id}", 999999)
				.contentType(MediaType.APPLICATION_JSON).content(atualizacaoJson("FIBRA", false)))
				.andExpect(status().isNotFound());

		long id = publicarChamado("Validacao", "Teste de validacao");

		mvc.perform(put("/api/chamados/tecnico/{id}", id)
				.contentType(MediaType.APPLICATION_JSON).content(atualizacaoJson("SATELITE", false)))
				.andExpect(status().isBadRequest());

		mvc.perform(put("/api/chamados/tecnico/{id}", id)
				.contentType(MediaType.APPLICATION_JSON)
				.content(atualizacaoJson("FIBRA", false).replace("\"velocidadeContratada\": 500", "\"velocidadeContratada\": -1")))
				.andExpect(status().isBadRequest())
				.andExpect(jsonPath("$.velocidadeContratada", is("A velocidade contratada não pode ser negativa")));
	}

}
