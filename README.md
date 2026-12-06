# MS-AV-03 - Microsserviços com Kafka

## Sistema de Gerenciamento de Chamados

Solução para a atividade [MS-AV-03-Microserviços-Kafka](https://github.com/esensato/ms-2026-02/blob/main/MS-AV-03-Microservi%C3%A7os-Kafka.md): uma operadora de internet recebe chamados de clientes, faz a triagem em um serviço central e encaminha cada chamado, por filas **Kafka**, para o setor responsável.

| Microsserviço | Pasta | Porta | Papel |
|---|---|---|---|
| MS 1 - Atendimento e Triagem | `ticket-service` | 8081 | Recebe o chamado, grava na base própria e publica na fila da categoria |
| MS 2 - Atendimento Técnico | `technical-service` | 8082 | Consome a fila `chamado-tecnico` |
| MS 3 - Atendimento Financeiro | `financial-service` | 8083 | Consome a fila `chamado-financeiro` |
| MS 4 - Spring Cloud Config Server | `config-server` | 8888 | Centraliza porta, Kafka e H2 de cada serviço (pasta `config-repo`) |

## Arquitetura

```mermaid
flowchart LR
    cliente([Cliente / atendente]) -- POST /api/chamados --> ticket[ticket-service<br/>:8081<br/>H2 ticketdb]
    ticket -- categoria TECNICO --> qt[[fila chamado-tecnico]]
    ticket -- categoria FINANCEIRO --> qf[[fila chamado-financeiro]]
    qt --> tec[technical-service<br/>:8082<br/>H2 technicaldb]
    qf --> fin[financial-service<br/>:8083<br/>H2 financialdb]
    tec -. extensão .-> qh[[fila chamado-historico]]
    fin -. extensão .-> qh
    qh -.-> ticket
    config[(config-server :8888<br/>config-repo)] -. porta / Kafka / H2 .-> ticket & tec & fin
```

1. O `ticket-service` grava o chamado (status `ABERTO`) e registra o evento no histórico.
2. A triagem escolhe a fila pela categoria: `TECNICO` -> `chamado-tecnico`, `FINANCEIRO` -> `chamado-financeiro`.
3. A mensagem leva somente **id**, **nome do cliente** e **descrição do problema**:
   ```json
   {"id": 1, "nomeCliente": "Maria da Silva", "descricao": "Internet caindo várias vezes ao dia"}
   ```
4. O serviço do setor grava o chamado na sua base com esses três atributos (os demais ficam nulos), simula o encaminhamento para a equipe (log `[SIMULAÇÃO]`) e depois recebe os demais dados pelo `PUT`.
5. **Extensão:** os setores devolvem o andamento pela fila `chamado-historico`, e o `ticket-service` grava esses eventos no histórico do chamado. É isso que alimenta o `GET /api/chamados/{id}/historico` com o que aconteceu em cada setor.

## Estrutura do repositório

```
├── config-repo/                 # configurações centralizadas lidas pelo config-server
│   ├── application.properties   #   comuns: Kafka (bootstrap, serializers, tópicos) e H2
│   ├── ticket-service.properties
│   ├── technical-service.properties
│   └── financial-service.properties
├── config-server/               # MS 4
├── ticket-service/              # MS 1
├── technical-service/           # MS 2
├── financial-service/           # MS 3
├── scripts/
│   ├── teste-fluxo.sh           # teste ponta a ponta (Linux / macOS / Git Bash)
│   └── teste-fluxo.ps1          # teste ponta a ponta (PowerShell)
├── docs/                        # saídas dos testes ponta a ponta
├── requests.http                # requisições de exemplo (VS Code REST Client / IntelliJ)
└── docker-compose.yml
```

## Tecnologias

- Java 17, Spring Boot 4.1.2, Spring Cloud 2025.1.4 (Config Server / Config Client)
- Spring for Apache Kafka (`spring-boot-starter-kafka`) com mensagens JSON
- Spring Data JPA + H2 (uma base por serviço, em arquivo `./data`)
- springdoc-openapi 3.2.0 (Swagger UI), Spring Boot Actuator
- Testes: JUnit 5, MockMvc, Kafka embarcado (`@EmbeddedKafka`), Awaitility

## MS 4 - Config Server

O `config-server` usa o perfil `native` e lê a pasta `config-repo` deste repositório. Ele disponibiliza, para cada serviço:

| Configuração | Onde está |
|---|---|
| Porta (`server.port`) | `config-repo/<serviço>.properties` |
| Kafka: `spring.kafka.bootstrap-servers`, serializers JSON, tópicos (`topic.name.*`) | `config-repo/application.properties` |
| Kafka: `group-id` e tipo da mensagem consumida | `config-repo/<serviço>.properties` |
| H2: URL da base de cada serviço | `config-repo/<serviço>.properties` |
| H2: driver, usuário, senha, dialeto, console | `config-repo/application.properties` |

Cada serviço tem apenas isto no seu `application.properties`:

```properties
spring.application.name=ticket-service
spring.config.import=configserver:${CONFIG_SERVER_URL:http://localhost:8888}
```

Consultar as configurações:

```bash
curl http://localhost:8888/ticket-service/default
curl http://localhost:8888/technical-service/default
curl http://localhost:8888/financial-service/default
```

> O endereço do Kafka é `${KAFKA_BOOTSTRAP_SERVERS:localhost:9092}`: `localhost:9092` na máquina local e `kafka:29092` quando os serviços rodam no docker-compose.
> Para usar um repositório **Git** (como na aula) em vez da pasta local, há um bloco comentado em `config-server/src/main/resources/application.properties`.

## Como executar

### Opção A - serviços na máquina, Kafka no Docker (ou instalado)

1. Subir o Kafka:
   ```bash
   docker compose up -d kafka
   ```
   Ou subir o Kafka instalado localmente, como na aula (`kafka-server-start.bat ..\config\server.properties`). Os tópicos são criados pelos próprios serviços (`KafkaConfig`).
2. Subir o **config-server primeiro** e depois os três serviços, cada um em um terminal (no Windows use `mvnw.cmd`):
   ```bash
   cd config-server     && ./mvnw spring-boot:run
   cd ticket-service    && ./mvnw spring-boot:run
   cd technical-service && ./mvnw spring-boot:run
   cd financial-service && ./mvnw spring-boot:run
   ```

### Opção B - tudo no Docker

```bash
docker compose up -d --build
docker compose ps
```

Para ver as filas e mensagens pela interface web do Kafka (http://localhost:8090):

```bash
docker compose --profile ferramentas up -d kafka-ui
```

Para parar: `docker compose down` (`down -v` apaga também as bases H2).

## Endpoints

### MS 1 - ticket-service (http://localhost:8081)

| Método | Endpoint | Descrição |
|---|---|---|
| POST | `/api/chamados` | Abrir chamado (201 + `Location`) |
| GET | `/api/chamados/{id}` | Consultar chamado |
| GET | `/api/chamados` | Listar chamados (filtros opcionais `?categoria=` e `?status=`) |
| GET | `/api/chamados/{id}/historico` | Consultar histórico |
| PUT | `/api/chamados/{id}/fechar` | *Extensão:* muda o status para `FECHADO` |

```bash
curl -X POST http://localhost:8081/api/chamados -H "Content-Type: application/json" -d '{
  "nomeCliente": "Maria da Silva",
  "email": "maria@email.com",
  "telefone": "(11) 99999-0000",
  "categoria": "TECNICO",
  "descricao": "Internet caindo várias vezes ao dia"
}'
```

Chamado: `id`, `nomeCliente`, `email`, `telefone`, `categoria` (`TECNICO` / `FINANCEIRO`), `descricao`, `status` (`ABERTO` / `FECHADO`), `dataAbertura`. `id`, `status` e `dataAbertura` são preenchidos pelo serviço.

Exemplo de histórico:

```json
[
  {"id": 1, "idChamado": 1, "dataHora": "2026-12-06T12:37:56", "evento": "Chamado aberto - categoria TECNICO"},
  {"id": 2, "idChamado": 1, "dataHora": "2026-12-06T12:37:56", "evento": "Chamado encaminhado para a fila chamado-tecnico"},
  {"id": 5, "idChamado": 1, "dataHora": "2026-12-06T12:37:57", "evento": "[TECNICO] Chamado recebido pelo atendimento técnico e encaminhado para a equipe técnica"},
  {"id": 7, "idChamado": 1, "dataHora": "2026-12-06T12:37:58", "evento": "[TECNICO] Dados técnicos atualizados - visita técnica necessária"}
]
```

### MS 2 - technical-service (http://localhost:8082)

| Método | Endpoint | Descrição |
|---|---|---|
| PUT | `/api/chamados/tecnico/{id}` | Atualizar os dados do chamado |
| GET | `/api/chamados/tecnico/{id}` | Consultar chamado técnico |
| GET | `/api/chamados/tecnico` | Listar chamados técnicos (filtro opcional `?necessitaVisita=true`) |

```bash
curl -X PUT http://localhost:8082/api/chamados/tecnico/1 -H "Content-Type: application/json" -d '{
  "tipoConexao": "FIBRA",
  "velocidadeContratada": 500,
  "velocidadeInformada": 20,
  "possuiSinal": true,
  "enderecoInstalacao": "Rua das Flores, 100 - São Paulo/SP",
  "necessitaVisita": true
}'
```

Chamado técnico: `id`, `nomeCliente`, `descricao` (vindos da fila e não alterados pelo PUT), `tipoConexao` (`FIBRA` / `RADIO` / `CABO`), `velocidadeContratada`, `velocidadeInformada` (Mbps), `possuiSinal`, `enderecoInstalacao`, `necessitaVisita`.

### MS 3 - financial-service (http://localhost:8083)

| Método | Endpoint | Descrição |
|---|---|---|
| PUT | `/api/chamados/financeiro/{id}` | Atualizar os dados do chamado |
| GET | `/api/chamados/financeiro/{id}` | Consultar chamado financeiro |
| GET | `/api/chamados/financeiro` | Listar chamados financeiros (filtro opcional `?numeroFatura=`) |

```bash
curl -X PUT http://localhost:8083/api/chamados/financeiro/2 -H "Content-Type: application/json" -d '{
  "numeroFatura": "FAT-2026-000123",
  "valorFatura": 129.90,
  "dataVencimento": "2026-12-10",
  "dataPagamento": "2026-12-08",
  "formaPagamento": "PIX"
}'
```

Chamado financeiro: `id`, `nomeCliente`, `descricao` (vindos da fila), `numeroFatura`, `valorFatura`, `dataVencimento`, `dataPagamento` (formato `AAAA-MM-DD`), `formaPagamento` (`PIX` / `BOLETO` / `CARTAO`).

### Respostas de erro

- `404` `{"erro": "Chamado não localizado!"}`
- `400` campo a campo na validação (ex.: `{"email": "E-mail inválido"}`) ou `{"erro": "..."}` para JSON inválido / valor fora da lista (ex.: `categoria: "COMERCIAL"`).

### Documentação e bases H2

| Serviço | Swagger UI | Console H2 | JDBC URL |
|---|---|---|---|
| ticket-service | http://localhost:8081/swagger-ui.html | http://localhost:8081/h2-console | `jdbc:h2:file:./data/ticketdb` |
| technical-service | http://localhost:8082/swagger-ui.html | http://localhost:8082/h2-console | `jdbc:h2:file:./data/technicaldb` |
| financial-service | http://localhost:8083/swagger-ui.html | http://localhost:8083/h2-console | `jdbc:h2:file:./data/financialdb` |

Usuário `sa`, senha `password`.

## Testes

### Automatizados (22 testes)

```bash
cd config-server && ./mvnw test       # 4 testes: o config-server entrega porta, Kafka e H2 de cada serviço
cd ticket-service && ./mvnw test      # 6 testes
cd technical-service && ./mvnw test   # 6 testes
cd financial-service && ./mvnw test   # 6 testes
```

Os testes dos serviços usam Kafka embarcado e importam os **mesmos arquivos do `config-repo`**. Não é preciso ter Kafka nem config-server no ar para rodá-los. Eles verificam:

- a triagem para a fila correta e o conteúdo exato da mensagem (somente `id`, `nomeCliente`, `descricao`);
- a gravação apenas dos três atributos ao consumir a fila e o preenchimento dos demais pelo `PUT`, sem alterar os dados vindos da fila;
- a mensagem duplicada que não sobrescreve dados já preenchidos e a mensagem inválida (JSON quebrado) que não trava o consumidor;
- o histórico com os eventos dos setores, as listagens e os filtros, e as respostas 400 e 404.

### Ponta a ponta

Com o Kafka e os quatro serviços no ar:

```bash
bash scripts/teste-fluxo.sh                                    # Linux, macOS, Git Bash
powershell -ExecutionPolicy Bypass -File scripts\teste-fluxo.ps1   # Windows
```

O script percorre o fluxo inteiro: configurações do config-server, abertura de chamados, consumo das filas, PUTs, consultas, histórico e fechamento. Saídas de execuções aprovadas:

- [`docs/resultado-teste-fluxo-docker.txt`](docs/resultado-teste-fluxo-docker.txt): ambiente completo com `docker compose up -d --build`, teste em PowerShell no Windows;
- [`docs/resultado-teste-fluxo.txt`](docs/resultado-teste-fluxo.txt): serviços executados pelos jars, teste em bash.

## Decisões de projeto

- **Mensagens JSON sem header de tipo:** os serviços não compartilham classes Java. Cada um tem o seu `ChamadoMensagem`, e o tipo de destino vem da configuração (`spring.json.value.default.type`).
- **`ErrorHandlingDeserializer`:** uma mensagem inválida na fila é registrada no log e descartada, sem deixar o consumidor preso em loop.
- **Idempotência no consumo:** se a mesma mensagem chegar duas vezes, o serviço não sobrescreve um chamado que já recebeu dados pelo `PUT`.
- **Chave da mensagem = id do chamado:** todas as mensagens de um chamado caem na mesma partição, o que preserva a ordem.
- **H2 em arquivo:** os dados sobrevivem ao reinício. No Docker ficam em volumes (`ticket-data`, `technical-data`, `financial-data`).
- **Desacoplamento:** se o `technical-service` estiver parado, o chamado aberto fica na fila e é consumido quando o serviço voltar. Isso foi verificado no teste ponta a ponta.
