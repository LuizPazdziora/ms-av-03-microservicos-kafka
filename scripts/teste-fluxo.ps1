# Teste ponta a ponta do Sistema de Gerenciamento de Chamados (Windows PowerShell 5.1 ou PowerShell 7)
# Pre-requisito: Kafka + config-server + ticket-service + technical-service + financial-service no ar.
# Uso:  powershell -ExecutionPolicy Bypass -File scripts\teste-fluxo.ps1

# acentos corretos no console do Windows
[Console]::OutputEncoding = [System.Text.Encoding]::UTF8

$CONFIG     = "http://localhost:8888"
$TICKET     = "http://localhost:8081"
$TECNICO    = "http://localhost:8082"
$FINANCEIRO = "http://localhost:8083"

$script:Falhas = 0
function Ok($msg)    { Write-Host "  [OK]    $msg" -ForegroundColor Green }
function Falha($msg) { Write-Host "  [FALHA] $msg" -ForegroundColor Red; $script:Falhas++ }
function Passo($msg) { Write-Host ""; Write-Host "== $msg" -ForegroundColor Cyan }

# executa a requisicao e devolve @{ Status = ...; Body = ... } sem lancar erro em 4xx/5xx
function Req($metodo, $url, $json) {
    $params = @{ Uri = $url; Method = $metodo; UseBasicParsing = $true }
    if ($json) {
        $params.Body = [System.Text.Encoding]::UTF8.GetBytes($json)
        $params.ContentType = "application/json; charset=utf-8"
    }
    try {
        $r = Invoke-WebRequest @params
        # le o corpo como UTF-8 (o PowerShell 5.1 assume ISO-8859-1 quando a resposta nao informa o charset)
        $body = [System.Text.Encoding]::UTF8.GetString($r.RawContentStream.ToArray())
        return @{ Status = [int]$r.StatusCode; Body = $body }
    } catch {
        $resp = $_.Exception.Response
        if ($null -eq $resp) { return @{ Status = 0; Body = $_.Exception.Message } }
        $body = $_.ErrorDetails.Message
        if (-not $body) {
            try {
                $reader = New-Object System.IO.StreamReader($resp.GetResponseStream())
                $body = $reader.ReadToEnd()
            } catch { $body = "" }
        }
        return @{ Status = [int]$resp.StatusCode; Body = [string]$body }
    }
}

function EsperaStatus($r, $esperado, $descricao) {
    if ($r.Status -eq $esperado) { Ok "$descricao (HTTP $($r.Status))" }
    else { Falha "$descricao - esperado HTTP $esperado, recebido $($r.Status): $($r.Body)" }
}

function Contem($r, $trecho, $descricao) {
    if ($r.Body.Contains($trecho)) { Ok $descricao }
    else { Falha "$descricao - '$trecho' nao encontrado em: $($r.Body)" }
}

function IdDe($r) { return ($r.Body | ConvertFrom-Json).id }

function AguardaChamado($url, $descricao) {
    for ($i = 0; $i -lt 30; $i++) {
        $r = Req "GET" $url
        if ($r.Status -eq 200) { Ok $descricao; return $r }
        Start-Sleep -Seconds 1
    }
    Falha "$descricao - chamado nao chegou pela fila em 30s (ultimo HTTP $($r.Status))"
    return $r
}

Passo "1. Config Server disponibiliza as configuracoes"
foreach ($s in @(@("ticket-service", "8081"), @("technical-service", "8082"), @("financial-service", "8083"))) {
    $r = Req "GET" "$CONFIG/$($s[0])/default"
    Contem $r "`"server.port`":`"$($s[1])`"" "$($s[0]) -> server.port=$($s[1])"
}
Contem $r "spring.kafka.bootstrap-servers" "configuracao do Kafka publicada"
Contem $r "jdbc:h2:file:./data/financialdb" "configuracao do H2 publicada"

Passo "2. ticket-service - abrir chamados (POST /api/chamados)"
$r = Req "POST" "$TICKET/api/chamados" '{"nomeCliente":"Maria da Silva","email":"maria@email.com","telefone":"(11) 99999-0000","categoria":"TECNICO","descricao":"Internet caindo varias vezes ao dia"}'
EsperaStatus $r 201 "chamado TECNICO aberto"
Contem $r '"status":"ABERTO"' "status inicial ABERTO"
$ID_TEC = IdDe $r
Write-Host "         id do chamado tecnico: $ID_TEC"

$r = Req "POST" "$TICKET/api/chamados" '{"nomeCliente":"Joao Pereira","email":"joao@email.com","telefone":"(11) 98888-1111","categoria":"FINANCEIRO","descricao":"Cobranca em duplicidade na fatura de novembro"}'
EsperaStatus $r 201 "chamado FINANCEIRO aberto"
$ID_FIN = IdDe $r
Write-Host "         id do chamado financeiro: $ID_FIN"

$r = Req "POST" "$TICKET/api/chamados" '{"nomeCliente":"","email":"invalido","categoria":"COMERCIAL"}'
EsperaStatus $r 400 "chamado invalido rejeitado"

Passo "3. Consumo das filas chamado-tecnico e chamado-financeiro"
$r = AguardaChamado "$TECNICO/api/chamados/tecnico/$ID_TEC" "technical-service recebeu o chamado $ID_TEC"
Contem $r '"tipoConexao":null' "somente id, nomeCliente e descricao preenchidos"
$r = AguardaChamado "$FINANCEIRO/api/chamados/financeiro/$ID_FIN" "financial-service recebeu o chamado $ID_FIN"
Contem $r '"numeroFatura":null' "somente id, nomeCliente e descricao preenchidos"
EsperaStatus (Req "GET" "$TECNICO/api/chamados/tecnico/$ID_FIN") 404 "chamado financeiro NAO foi para o technical-service"
EsperaStatus (Req "GET" "$FINANCEIRO/api/chamados/financeiro/$ID_TEC") 404 "chamado tecnico NAO foi para o financial-service"

Passo "4. Atualizar os dados (PUT)"
$r = Req "PUT" "$TECNICO/api/chamados/tecnico/$ID_TEC" '{"tipoConexao":"FIBRA","velocidadeContratada":500,"velocidadeInformada":20,"possuiSinal":true,"enderecoInstalacao":"Rua das Flores, 100 - Sao Paulo/SP","necessitaVisita":true}'
EsperaStatus $r 200 "PUT /api/chamados/tecnico/$ID_TEC"
Contem $r '"necessitaVisita":true' "dados tecnicos gravados"
$r = Req "PUT" "$FINANCEIRO/api/chamados/financeiro/$ID_FIN" '{"numeroFatura":"FAT-2026-000123","valorFatura":129.90,"dataVencimento":"2026-12-10","dataPagamento":"2026-12-08","formaPagamento":"PIX"}'
EsperaStatus $r 200 "PUT /api/chamados/financeiro/$ID_FIN"
Contem $r '"formaPagamento":"PIX"' "dados da fatura gravados"

Passo "5. Consultas e listagens (GET)"
EsperaStatus (Req "GET" "$TICKET/api/chamados/$ID_TEC") 200 "GET /api/chamados/$ID_TEC"
EsperaStatus (Req "GET" "$TICKET/api/chamados") 200 "GET /api/chamados"
EsperaStatus (Req "GET" "$TECNICO/api/chamados/tecnico") 200 "GET /api/chamados/tecnico"
EsperaStatus (Req "GET" "$FINANCEIRO/api/chamados/financeiro") 200 "GET /api/chamados/financeiro"
EsperaStatus (Req "GET" "$TICKET/api/chamados/999999") 404 "chamado inexistente"

Passo "6. Historico (GET /api/chamados/{id}/historico)"
Start-Sleep -Seconds 2
$r = Req "GET" "$TICKET/api/chamados/$ID_TEC/historico"
EsperaStatus $r 200 "historico do chamado $ID_TEC"
Contem $r "Chamado aberto" "evento de abertura"
Contem $r "fila chamado-tecnico" "evento de encaminhamento para a fila"
Contem $r "[TECNICO] Chamado recebido" "evento devolvido pelo technical-service"
Contem $r "[TECNICO] Dados t" "evento da atualizacao tecnica"
($r.Body | ConvertFrom-Json) | Format-Table dataHora, evento -AutoSize | Out-String | Write-Host
$r = Req "GET" "$TICKET/api/chamados/$ID_FIN/historico"
Contem $r "fila chamado-financeiro" "chamado $ID_FIN encaminhado para a fila financeira"
Contem $r "[FINANCEIRO] Dados da fatura atualizados" "evento devolvido pelo financial-service"

Passo "7. Fechar chamado (extensao)"
$r = Req "PUT" "$TICKET/api/chamados/$ID_TEC/fechar"
EsperaStatus $r 200 "PUT /api/chamados/$ID_TEC/fechar"
Contem $r '"status":"FECHADO"' "status FECHADO"

Write-Host ""
if ($script:Falhas -eq 0) { Write-Host "RESULTADO: todos os passos aprovados" -ForegroundColor Green }
else { Write-Host "RESULTADO: $($script:Falhas) falha(s)" -ForegroundColor Red }
exit $script:Falhas
