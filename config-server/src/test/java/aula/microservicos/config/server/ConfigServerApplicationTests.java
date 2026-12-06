package aula.microservicos.config.server;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;
import static org.hamcrest.Matchers.hasItem;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.test.web.servlet.MockMvc;

@SpringBootTest
@AutoConfigureMockMvc
class ConfigServerApplicationTests {

	@Autowired
	private MockMvc mvc;

	@Test
	void contextLoads() {
	}

	@Test
	void disponibilizaConfiguracaoDoTicketService() throws Exception {
		mvc.perform(get("/ticket-service/default"))
				.andExpect(status().isOk())
				.andExpect(jsonPath("$.propertySources[*].source['server.port']", hasItem("8081")))
				.andExpect(jsonPath("$.propertySources[*].source['spring.datasource.url']",
						hasItem("jdbc:h2:file:./data/ticketdb")))
				.andExpect(jsonPath("$.propertySources[*].source['spring.kafka.bootstrap-servers']",
						hasItem("${KAFKA_BOOTSTRAP_SERVERS:localhost:9092}")));
	}

	@Test
	void disponibilizaConfiguracaoDoTechnicalService() throws Exception {
		mvc.perform(get("/technical-service/default"))
				.andExpect(status().isOk())
				.andExpect(jsonPath("$.propertySources[*].source['server.port']", hasItem("8082")))
				.andExpect(jsonPath("$.propertySources[*].source['spring.datasource.url']",
						hasItem("jdbc:h2:file:./data/technicaldb")));
	}

	@Test
	void disponibilizaConfiguracaoDoFinancialService() throws Exception {
		mvc.perform(get("/financial-service/default"))
				.andExpect(status().isOk())
				.andExpect(jsonPath("$.propertySources[*].source['server.port']", hasItem("8083")))
				.andExpect(jsonPath("$.propertySources[*].source['spring.datasource.url']",
						hasItem("jdbc:h2:file:./data/financialdb")));
	}

}
