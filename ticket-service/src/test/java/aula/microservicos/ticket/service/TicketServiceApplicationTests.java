package aula.microservicos.ticket.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.everyItem;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.put;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.time.Duration;
import java.util.Map;
import java.util.UUID;
import java.util.stream.StreamSupport;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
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
		"spring.datasource.url=jdbc:h2:mem:ticketdb-test;DB_CLOSE_DELAY=-1"
})
@AutoConfigureMockMvc
@EmbeddedKafka(partitions = 1, topics = { "chamado-tecnico", "chamado-financeiro", "chamado-historico" })
class TicketServiceApplicationTests {

	private static final JsonMapper JSON = JsonMapper.builder().build();

	@Autowired
	private MockMvc mvc;

	@Autowired
	private EmbeddedKafkaBroker broker;

	@Autowired
	private HistoricoService historico;

	private String chamadoJson(String categoria, String descricao) {
		return """
				{
				  "nomeCliente": "Maria da Silva",
				  "email": "maria@email.com",
				  "telefone": "(11) 99999-0000",
				  "categoria": "%s",
				  "descricao": "%s"
				}
				""".formatted(categoria, descricao);
	}

	private long abrirChamado(String categoria, String descricao) throws Exception {
		String resposta = mvc.perform(post("/api/chamados")
				.contentType(MediaType.APPLICATION_JSON)
				.content(chamadoJson(categoria, descricao)))
				.andExpect(status().isCreated())
				.andExpect(header().exists("Location"))
				.andExpect(jsonPath("$.id", notNullValue()))
				.andExpect(jsonPath("$.status", is("ABERTO")))
				.andExpect(jsonPath("$.categoria", is(categoria)))
				.andExpect(jsonPath("$.dataAbertura", notNullValue()))
				.andReturn().getResponse().getContentAsString();
		return JSON.readTree(resposta).get("id").asLong();
	}

	// lê a fila até encontrar a mensagem cuja chave é o id do chamado
	private JsonNode lerMensagem(String topico, long idChamado) {
		Map<String, Object> props = KafkaTestUtils.consumerProps(broker, "teste-" + UUID.randomUUID(), false);
		props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
		try (Consumer<String, String> consumer = new DefaultKafkaConsumerFactory<>(props,
				new StringDeserializer(), new StringDeserializer()).createConsumer()) {
			broker.consumeFromAnEmbeddedTopic(consumer, topico);
			long limite = System.currentTimeMillis() + 10_000;
			while (System.currentTimeMillis() < limite) {
				for (ConsumerRecord<String, String> r : KafkaTestUtils.getRecords(consumer, Duration.ofSeconds(2))) {
					if (String.valueOf(idChamado).equals(r.key())) {
						return JSON.readTree(r.value());
					}
				}
			}
		}
		throw new AssertionError("Mensagem do chamado " + idChamado + " não encontrada na fila " + topico);
	}

	private boolean historicoContem(long idChamado, String trecho) {
		return StreamSupport.stream(historico.consultar(idChamado).spliterator(), false)
				.anyMatch(h -> h.evento.contains(trecho));
	}

	@Test
	void chamadoTecnicoEhEncaminhadoParaFilaChamadoTecnico() throws Exception {
		long id = abrirChamado("TECNICO", "Sem conexao desde ontem");

		JsonNode mensagem = lerMensagem("chamado-tecnico", id);
		// somente id, nome do cliente e descrição seguem para a fila
		assertThat(mensagem.propertyNames()).containsExactlyInAnyOrder("id", "nomeCliente", "descricao");
		assertThat(mensagem.get("id").asLong()).isEqualTo(id);
		assertThat(mensagem.get("nomeCliente").asString()).isEqualTo("Maria da Silva");
		assertThat(mensagem.get("descricao").asString()).isEqualTo("Sem conexao desde ontem");

		await().atMost(Duration.ofSeconds(10))
				.until(() -> historicoContem(id, "Chamado encaminhado para a fila chamado-tecnico"));
	}

	@Test
	void chamadoFinanceiroEhEncaminhadoParaFilaChamadoFinanceiro() throws Exception {
		long id = abrirChamado("FINANCEIRO", "Segunda via do boleto");

		JsonNode mensagem = lerMensagem("chamado-financeiro", id);
		assertThat(mensagem.get("id").asLong()).isEqualTo(id);
		assertThat(mensagem.get("descricao").asString()).isEqualTo("Segunda via do boleto");

		await().atMost(Duration.ofSeconds(10))
				.until(() -> historicoContem(id, "Chamado encaminhado para a fila chamado-financeiro"));
	}

	@Test
	void consultaListaEFiltraChamados() throws Exception {
		long id = abrirChamado("FINANCEIRO", "Pagamento nao reconhecido");

		mvc.perform(get("/api/chamados/{id}", id))
				.andExpect(status().isOk())
				.andExpect(jsonPath("$.email", is("maria@email.com")))
				.andExpect(jsonPath("$.telefone", is("(11) 99999-0000")));

		mvc.perform(get("/api/chamados"))
				.andExpect(status().isOk())
				.andExpect(jsonPath("$[*].id", hasItem((int) id)));

		mvc.perform(get("/api/chamados").param("categoria", "FINANCEIRO"))
				.andExpect(status().isOk())
				.andExpect(jsonPath("$[*].categoria", everyItem(is("FINANCEIRO"))));
	}

	@Test
	void chamadoInexistenteRetorna404() throws Exception {
		mvc.perform(get("/api/chamados/{id}", 999999))
				.andExpect(status().isNotFound())
				.andExpect(jsonPath("$.erro", is("Chamado não localizado!")));
		mvc.perform(get("/api/chamados/{id}/historico", 999999))
				.andExpect(status().isNotFound());
	}

	@Test
	void dadosInvalidosRetornam400() throws Exception {
		mvc.perform(post("/api/chamados")
				.contentType(MediaType.APPLICATION_JSON)
				.content("{\"email\": \"invalido\"}"))
				.andExpect(status().isBadRequest())
				.andExpect(jsonPath("$.nomeCliente", notNullValue()))
				.andExpect(jsonPath("$.email", is("E-mail inválido")))
				.andExpect(jsonPath("$.categoria", notNullValue()))
				.andExpect(jsonPath("$.descricao", notNullValue()));

		mvc.perform(post("/api/chamados")
				.contentType(MediaType.APPLICATION_JSON)
				.content(chamadoJson("COMERCIAL", "categoria inexistente")))
				.andExpect(status().isBadRequest())
				.andExpect(jsonPath("$.erro", notNullValue()));
	}

	@Test
	void historicoRegistraEventosDosSetoresEFechamento() throws Exception {
		long id = abrirChamado("TECNICO", "Roteador reiniciando");

		// simula o retorno do technical-service pela fila chamado-historico (JSON sem header de tipo)
		Map<String, Object> props = KafkaTestUtils.producerProps(broker);
		KafkaTemplate<String, String> template = new KafkaTemplate<>(new DefaultKafkaProducerFactory<>(props,
				new org.apache.kafka.common.serialization.StringSerializer(),
				new org.apache.kafka.common.serialization.StringSerializer()));
		template.send("chamado-historico", String.valueOf(id),
				"{\"idChamado\": " + id + ", \"setor\": \"TECNICO\", \"descricao\": \"Encaminhado para a equipe tecnica\"}").get();

		await().atMost(Duration.ofSeconds(10))
				.until(() -> historicoContem(id, "[TECNICO] Encaminhado para a equipe tecnica"));

		mvc.perform(put("/api/chamados/{id}/fechar", id))
				.andExpect(status().isOk())
				.andExpect(jsonPath("$.status", is("FECHADO")));

		mvc.perform(get("/api/chamados/{id}/historico", id))
				.andExpect(status().isOk())
				.andExpect(jsonPath("$[0].evento", is("Chamado aberto - categoria TECNICO")))
				.andExpect(jsonPath("$[*].evento", hasItem("Chamado fechado")));
	}

}
