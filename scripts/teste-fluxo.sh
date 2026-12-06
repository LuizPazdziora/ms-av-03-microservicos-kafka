#!/usr/bin/env bash
# Teste ponta a ponta do Sistema de Gerenciamento de Chamados.
# Pré-requisito: Kafka + config-server + ticket-service + technical-service + financial-service no ar.
# Uso (Linux, macOS ou Git Bash no Windows):  bash scripts/teste-fluxo.sh
# Depende somente de curl, grep e sed.

CONFIG=${CONFIG:-http://localhost:8888}
TICKET=${TICKET:-http://localhost:8081}
TECNICO=${TECNICO:-http://localhost:8082}
FINANCEIRO=${FINANCEIRO:-http://localhost:8083}

FALHAS=0
ok()    { echo "  [OK]    $1"; }
falha() { echo "  [FALHA] $1"; FALHAS=$((FALHAS + 1)); }
passo() { echo; echo "== $1"; }

# executa curl e separa corpo e status HTTP
req() { # metodo url [json]
  if [ -n "$3" ]; then
    RESP=$(curl -s -w '\n%{http_code}' -X "$1" "$2" -H 'Content-Type: application/json' -d "$3")
  else
    RESP=$(curl -s -w '\n%{http_code}' -X "$1" "$2")
  fi
  STATUS=$(echo "$RESP" | tail -n1)
  BODY=$(echo "$RESP" | sed '$d')
}

espera_status() { # esperado descricao
  if [ "$STATUS" = "$1" ]; then ok "$2 (HTTP $STATUS)"; else falha "$2 - esperado HTTP $1, recebido $STATUS: $BODY"; fi
}

contem() { # texto descricao
  if echo "$BODY" | grep -q -- "$1"; then ok "$2"; else falha "$2 - '$1' não encontrado em: $BODY"; fi
}

id_de() { echo "$BODY" | grep -o '"id":[0-9]*' | head -n1 | cut -d: -f2; }

# aguarda até 30s o chamado chegar no serviço consumidor
aguarda_chamado() { # url descricao
  for _ in $(seq 1 30); do
    req GET "$1"
    [ "$STATUS" = "200" ] && { ok "$2"; return; }
    sleep 1
  done
  falha "$2 - chamado não chegou pela fila em 30s (último HTTP $STATUS)"
}

passo "1. Config Server disponibiliza as configurações"
for s in ticket-service:8081 technical-service:8082 financial-service:8083; do
  req GET "$CONFIG/${s%%:*}/default"
  contem "\"server.port\":\"${s##*:}\"" "${s%%:*} -> server.port=${s##*:}"
done
contem "spring.kafka.bootstrap-servers" "configuração do Kafka publicada"
contem "jdbc:h2:file:./data/financialdb" "configuração do H2 publicada"

passo "2. ticket-service - abrir chamados (POST /api/chamados)"
req POST "$TICKET/api/chamados" '{"nomeCliente":"Maria da Silva","email":"maria@email.com","telefone":"(11) 99999-0000","categoria":"TECNICO","descricao":"Internet caindo varias vezes ao dia"}'
espera_status 201 "chamado TECNICO aberto"
contem '"status":"ABERTO"' "status inicial ABERTO"
ID_TEC=$(id_de); echo "         id do chamado técnico: $ID_TEC"

req POST "$TICKET/api/chamados" '{"nomeCliente":"Joao Pereira","email":"joao@email.com","telefone":"(11) 98888-1111","categoria":"FINANCEIRO","descricao":"Cobranca em duplicidade na fatura de novembro"}'
espera_status 201 "chamado FINANCEIRO aberto"
ID_FIN=$(id_de); echo "         id do chamado financeiro: $ID_FIN"

req POST "$TICKET/api/chamados" '{"nomeCliente":"","email":"invalido","categoria":"COMERCIAL"}'
espera_status 400 "chamado inválido rejeitado"

passo "3. Consumo das filas chamado-tecnico e chamado-financeiro"
aguarda_chamado "$TECNICO/api/chamados/tecnico/$ID_TEC" "technical-service recebeu o chamado $ID_TEC"
contem '"tipoConexao":null' "somente id, nomeCliente e descricao preenchidos"
aguarda_chamado "$FINANCEIRO/api/chamados/financeiro/$ID_FIN" "financial-service recebeu o chamado $ID_FIN"
contem '"numeroFatura":null' "somente id, nomeCliente e descricao preenchidos"

req GET "$TECNICO/api/chamados/tecnico/$ID_FIN"
espera_status 404 "chamado financeiro NÃO foi para o technical-service"
req GET "$FINANCEIRO/api/chamados/financeiro/$ID_TEC"
espera_status 404 "chamado técnico NÃO foi para o financial-service"

passo "4. Atualizar os dados (PUT)"
req PUT "$TECNICO/api/chamados/tecnico/$ID_TEC" '{"tipoConexao":"FIBRA","velocidadeContratada":500,"velocidadeInformada":20,"possuiSinal":true,"enderecoInstalacao":"Rua das Flores, 100 - Sao Paulo/SP","necessitaVisita":true}'
espera_status 200 "PUT /api/chamados/tecnico/$ID_TEC"
contem '"necessitaVisita":true' "dados técnicos gravados"

req PUT "$FINANCEIRO/api/chamados/financeiro/$ID_FIN" '{"numeroFatura":"FAT-2026-000123","valorFatura":129.90,"dataVencimento":"2026-12-10","dataPagamento":"2026-12-08","formaPagamento":"PIX"}'
espera_status 200 "PUT /api/chamados/financeiro/$ID_FIN"
contem '"formaPagamento":"PIX"' "dados da fatura gravados"

passo "5. Consultas e listagens (GET)"
req GET "$TICKET/api/chamados/$ID_TEC";            espera_status 200 "GET /api/chamados/$ID_TEC"
req GET "$TICKET/api/chamados";                    espera_status 200 "GET /api/chamados"
req GET "$TECNICO/api/chamados/tecnico";           espera_status 200 "GET /api/chamados/tecnico"
req GET "$FINANCEIRO/api/chamados/financeiro";     espera_status 200 "GET /api/chamados/financeiro"
req GET "$TICKET/api/chamados/999999";             espera_status 404 "chamado inexistente"

passo "6. Histórico (GET /api/chamados/{id}/historico)"
sleep 2
req GET "$TICKET/api/chamados/$ID_TEC/historico"
espera_status 200 "histórico do chamado $ID_TEC"
contem "Chamado aberto" "evento de abertura"
contem "fila chamado-tecnico" "evento de encaminhamento para a fila"
contem "\[TECNICO\] Chamado recebido" "evento devolvido pelo technical-service"
contem "visita técnica necessária" "evento da atualização técnica"
echo "$BODY" | sed 's/},{/}\n{/g' | sed 's/^/         /'

req GET "$TICKET/api/chamados/$ID_FIN/historico"
contem "fila chamado-financeiro" "chamado $ID_FIN encaminhado para a fila financeira"
contem "\[FINANCEIRO\] Dados da fatura atualizados" "evento devolvido pelo financial-service"

passo "7. Fechar chamado (extensão)"
req PUT "$TICKET/api/chamados/$ID_TEC/fechar"
espera_status 200 "PUT /api/chamados/$ID_TEC/fechar"
contem '"status":"FECHADO"' "status FECHADO"

echo
if [ "$FALHAS" -eq 0 ]; then echo "RESULTADO: todos os passos aprovados"; else echo "RESULTADO: $FALHAS falha(s)"; fi
exit "$FALHAS"
