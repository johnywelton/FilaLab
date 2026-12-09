# FilaLab

Uma central de solicitações de acesso, cadastro e faturamento para praticar observabilidade. Pela interface web você cria solicitações, acompanha a fila, consulta o histórico e reprocessa falhas. Cada execução produz eventos de negócio e medições de tempo. O MongoDB guarda o estado compartilhado entre as réplicas.

## Executar a aplicação

Use Linux, Python 3.12 e uma instância de MongoDB acessível. O pacote inclui a interface em português, a API Flask, o processador da fila e um gerador de tráfego. Abra um terminal na pasta que contém este README e inicie a aplicação.

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
export MONGODB_URI='mongodb://127.0.0.1:27017'
python -m filalab
```

Abra **http://localhost:8080/**. A URI acima serve para um MongoDB local de laboratório que aceite essa conexão. Para um banco autenticado, use o arquivo de credencial descrito abaixo. O usuário da aplicação precisa ler, gravar, agregar e criar índices no banco escolhido. A primeira inicialização cria a coleção `tickets` e os índices por meio do driver.

## Testar a reconexão com dois contêineres

Use a rede Docker do laboratório e o nome ou alias estável do banco na `MONGODB_URI` da aplicação. Por exemplo, se o contêiner se chama `mongo`, uma URI para um laboratório sem autenticação é `mongodb://mongo:27017/filalab`. O Docker resolve o nome quando os dois contêineres pertencem à mesma rede bridge criada pelo usuário. [Redes bridge do Docker](https://docs.docker.com/engine/network/drivers/bridge/)

1. Abra **Laboratório** com **Ao vivo** ativo. Mantenha a aba aberta e visível. Anote o total atual de solicitações.
2. No terminal do laboratório, execute `docker stop mongo`, trocando `mongo` pelo nome do seu contêiner. Aguarde o aviso de indisponibilidade. Inicie um lote de três solicitações e mantenha o lote aguardando.
3. Execute `docker start mongo` e acompanhe o painel. Quando a API recuperar o acesso ao banco, o aviso desaparece, o lote volta a avançar e o total aumenta em três. A confirmação de um envio interrompido usa a mesma chave da primeira tentativa.
4. Para acompanhar a recuperação pelo terminal, consulte `curl -i http://localhost:8080/health/ready`. Durante a queda o endpoint retorna 503. Depois da recuperação volta a 200. Os logs da aplicação registram as transições com `mongodb.unavailable` e `mongodb.ready`.

### Investigar a queda nos logs da aplicação

No terminal do laboratório, acompanhe `docker logs --since 10m -f filalab`. Substitua `filalab` pelo nome do contêiner da aplicação. Mesmo sem tráfego HTTP, o monitor registra `mongodb.unavailable` quando detecta que perdeu o acesso. Leia `message` e `action` para identificar o que aconteceu e por onde começar a verificação.

Em um `http.request` com `status_code=503`, procure `dependency=mongodb` e o `request_id` da chamada. O campo `failure_source=request` indica que a operação da requisição falhou no driver. Com `failure_source=monitor`, a API recusou a chamada e os detalhes descrevem a última verificação do banco. Na recuperação, `mongodb.ready` traz `recovered=true` e a duração observada em `elapsed_ms`. No Graylog, pesquise `service:filalab AND dependency:mongodb`.

## Primeiro exercício

1. Em **Nova solicitação**, escolha **Acesso → Falha controlada** e clique em **Criar solicitação**. A API confirma a entrada com HTTP 201. Em seguida, o worker reserva a solicitação e registra a falha.
2. Filtre por **Com falha**, abra o protocolo e copie o **ID da requisição** no histórico. A tela se atualiza a cada cinco segundos. O botão **Atualizar** permite consultar entre atualizações.
3. No Graylog, pesquise `service:filalab AND request_id:"SEU-UUID"`. Procure os eventos `ticket.created`, `ticket.claimed` e `ticket.failed`. O motivo do último evento é `falha_simulada`.
4. No mesmo protocolo, clique em **Reprocessar**. A segunda tentativa executa o perfil normal e recebe seu próprio ID de requisição. Para ver ambas no Graylog, use `service:filalab AND ticket_id:"ID-COMPLETO"`.
5. Em **Laboratório**, inicie um lote de 12 solicitações lentas. Com uma réplica, o processamento demora cerca de três segundos por item. Compare o tamanho da fila, a idade do item mais antigo e a duração das tentativas no Grafana.

| Cenário na tela | Comportamento por tentativa | O que medir |
| --- | --- | --- |
| Normal | Aproximadamente 350 ms de trabalho | Vazão e duração de referência |
| Lento | Aproximadamente 3 s de trabalho | Crescimento da fila e aumento do p95 |
| Falha controlada | Aproximadamente 650 ms até a falha inicial | Proporção de tentativas com falha e reprocessamentos |

Esses tempos representam trabalho simulado. O tempo de espera em fila é medido separadamente. Uma falha de negócio ocorre depois que a API aceitou a solicitação. Já uma falha de acesso ao banco durante um pedido HTTP pode produzir 503. Essa distinção permite criar dois alertas com diagnósticos diferentes.

## Roteiro de estudo na aba Laboratório

1. **Incidente com prazo.** Escolha a pausa do worker por 30 segundos e inicie um lote de seis solicitações normais. A API aceita novos protocolos e a fila cresce. Observe o contador até os workers voltarem a reservar itens. Os trabalhos que já estavam em execução podem terminar durante a pausa. Experimente depois o incidente de consultas lentas por 60 segundos. O FilaLab acrescenta 2 segundos às leituras de resumo, lista e detalhe. Você pode encerrar qualquer incidente ativo antes do prazo.
2. **SLO de conclusão.** Observe a meta de 95% das solicitações normais concluídas em até 10 segundos desde a criação. O painel considera cinco minutos de chegadas, encerrados há 10 segundos. Assim, um protocolo que segue na fila depois do prazo já aparece como perda. Sem solicitações elegíveis, a tela indica que ainda não há amostra. No laboratório com Prometheus, acompanhe o alerta `FilaLabSLOConclusao`: ele dispara após um minuto abaixo da meta. No Grafana, compare o percentual com o volume avaliado.
3. **Retentativas e DLQ.** Crie uma solicitação **Falha transitória**. Abra o protocolo e acompanhe as duas falhas, os prazos de 2 e 4 segundos e a conclusão na terceira tentativa. Repita com **Falha permanente** e abra **Na DLQ**. Após três falhas o item aguarda revisão. Reenviar pela interface inicia outro ciclo de três tentativas no mesmo protocolo e conserva o histórico. O perfil permanente continuará falhando enquanto você usar esse cenário.
4. **Rastreamento distribuído.** Com o exportador configurado, abra um protocolo novo e siga o link do Jaeger. Compare os spans do POST, do acesso ao MongoDB, da espera (`queue.wait`) e da execução (`worker.process`). No perfil transitório haverá esperas e execuções sucessivas no mesmo trace. Compare esse trace com um protocolo normal. O identificador também permite correlacionar logs de requisições e execuções que têm um span ativo.

### Conectar o rastreamento

Na stack Kubernetes, o instalador configura o envio por OTLP/HTTP ao Jaeger e imprime o port-forward da interface na porta 16686. Mantenha o port-forward do painel e o do Jaeger abertos em terminais distintos. O Jaeger de referência usa armazenamento em memória para o exercício.

Para testar com contêineres separados, use a rede Docker do laboratório. O exemplo supõe uma rede chamada `filalab-net` e disponibiliza a interface em `http://localhost:16686`.

```bash
docker run -d --name jaeger --network filalab-net \
  -p 127.0.0.1:16686:16686 cr.jaegertracing.io/jaegertracing/jaeger:2.13.0
```

Inclua no `docker run` **da aplicação** as variáveis `-e OTEL_EXPORTER_OTLP_TRACES_ENDPOINT=http://jaeger:4318/v1/traces` e `-e FILALAB_TRACE_VIEWER_URL=http://localhost:16686`. O primeiro endereço é resolvido pelo backend na rede dos contêineres. O segundo é aberto pelo navegador. Para rodar a aplicação diretamente no host, publique também `127.0.0.1:4318:4318` ao criar o Jaeger e use `http://127.0.0.1:4318/v1/traces` como endpoint OTLP. A exportação é opcional. Protocolos antigos continuam consultáveis pelo histórico e passam a mostrar um link somente quando houver um contexto de trace válido e uma interface configurada.

## Tráfego por mais tempo

Para comparar janelas no Prometheus, mantenha a aplicação em execução e gere dez minutos de tráfego em outro terminal.

```bash
python tools/trafego.py --duracao 600 --por-minuto 30 --perfil misto --semente 7
```

O script envia uma solicitação por vez à API. A semente repete a sequência de categorias e cenários, e cada execução cria novos protocolos. Cada linha mostra o cenário, o resultado HTTP e o ID de correlação. O perfil `estavel` cria apenas solicitações normais. O `misto` usa probabilidades de 70% normais, 20% lentas e 10% com falha. Em `incidente`, as proporções são 20%, 30% e 50%. O tempo aceita de 1 a 3.600 segundos e o ritmo de 1 a 120 solicitações por minuto. Use `--url` para apontar para o endereço do seu laboratório.

## Configuração da aplicação

| Variável | Padrão | Uso |
| --- | --- | --- |
| `MONGODB_URI_FILE` | Opcional | Caminho do arquivo com a URI completa em texto simples, por exemplo `/vault/secrets/mongodb-uri`. Tem prioridade sobre a variável de ambiente. |
| `MONGODB_URI` | Obrigatória se não houver arquivo | URI do driver. Os esquemas aceitos são `mongodb://` e `mongodb+srv://`. |
| `MONGODB_DB` | `filalab` | Banco que recebe as solicitações, independentemente do banco de autenticação da URI. |
| `PORT` | `8080` | Porta HTTP na qual o processo escuta em todas as interfaces. |
| `GRAYLOG_HOST` | Opcional | Host do input GELF UDP para envio direto, adicional ao JSON em stdout. |
| `GRAYLOG_PORT` | `12201` | Porta do input GELF UDP. |

**Vault.** Na sua integração com o Vault, renderize a URI em uma única linha no arquivo escolhido. A aplicação lê o segredo ao iniciar e usa o pool de conexões do PyMongo. Depois de rotacionar a credencial, faça um rollout para os novos processos lerem o arquivo atualizado. Um arquivo configurado e ilegível causa erro de inicialização. O navegador recebe apenas os dados da API. [Vault Agent Injector](https://developer.hashicorp.com/vault/docs/deploy/kubernetes/injector)

**Kubernetes.** O comando do processo é `python -m filalab`. Cada pod executa um processo HTTP com oito threads e um worker de fila. A escala horizontal ocorre pela quantidade de pods. Uma reserva atômica com token impede que dois workers finalizem a mesma tentativa. Se um pod cair após reservar uma solicitação, outro pode retomá-la após o vencimento da reserva de 12 segundos. A confirmação de criação aceita `Idempotency-Key` em formato UUID. Repetir a chave com o mesmo conteúdo devolve o protocolo existente. [Probes do Kubernetes](https://kubernetes.io/docs/concepts/workloads/pods/probes/)

| Endpoint | Consumidor | Comportamento |
| --- | --- | --- |
| `/` | Navegador | Painel da fila e laboratório de tráfego |
| `/health/live` | Liveness | HTTP 200 enquanto o processo atende HTTP |
| `/health/ready` | Readiness | HTTP 200 após a preparação do banco e um ping bem-sucedido. HTTP 503 na inicialização, na indisponibilidade do banco ou durante o encerramento. |
| `/metrics` | Prometheus | Exposição em texto, independente de uma consulta ao banco durante a coleta |

A fila e as credenciais pertencem ao backend. O front usa HTTP na mesma origem. A aplicação é destinada a um laboratório com acesso restrito e todos os participantes compartilham a mesma fila.

## Métricas e alertas

Colete `/metrics` por **pod** para acompanhar os contadores de cada processo. No Grafana, use essa instância de Prometheus como fonte de dados. Os exemplos assumem um job de coleta chamado `filalab`. Ajuste esse rótulo ao nome escolhido na sua infraestrutura.

| Pergunta | Consulta PromQL |
| --- | --- |
| Quantas solicitações entram por minuto por categoria? | `60 * sum by (category) (rate(filalab_tickets_created_total{job="filalab"}[5m]))` |
| Qual é o p95 do processamento em segundos? | `histogram_quantile(0.95, sum by (le) (rate(filalab_ticket_processing_duration_seconds_bucket{job="filalab"}[5m])))` |
| Quantas solicitações aguardam no banco compartilhado? | `max(filalab_queue_waiting{job="filalab"})` |
| Há quanto tempo a mais antiga aguarda? | `max(filalab_queue_oldest_wait_seconds{job="filalab"})` |
| Qual é a latência p95 de cada operação do MongoDB? | `histogram_quantile(0.95, sum by (le, operation) (rate(filalab_mongodb_operation_duration_seconds_bucket{job="filalab"}[5m])))` |
| Quais rotas devolvem erros HTTP 5xx? | `sum by (route) (rate(filalab_http_requests_total{job="filalab",status_class="5xx"}[5m]))` |
| Algum processo detectou o MongoDB indisponível? | `min(filalab_mongodb_up{job="filalab"}) == 0` |

Amostras de fila representam o **mesmo banco** em todos os pods, por isso os exemplos usam `max`. Elas são atualizadas aproximadamente a cada três segundos e assumem `NaN` quando a amostra está indisponível. Contadores são locais a cada processo e reiniciam com ele. Para séries temporais use `rate` ou `increase` antes de agregar. Os registros persistidos na coleção dão o total histórico. Para observar uma queda do banco, mantenha a coleta direta de pods inclusive enquanto a readiness retorna 503. Use o indicador `up` do próprio Prometheus para reconhecer falhas de scrape.

Para experimentar um alerta de **falhas de processamento**, use a expressão abaixo com duração de dois minutos na sua regra do Prometheus. Ela exige pelo menos 20 tentativas finalizadas em cinco minutos e mais de 20% com falha. Rode o perfil `incidente` a 30 solicitações por minuto por dez minutos para exercitá-la. O Prometheus avalia a regra e o Alertmanager agrupa e encaminha a notificação ao destino que você configurar. [Alertas do Prometheus](https://prometheus.io/docs/alerting/latest/overview/)

```promql
(
  sum(increase(filalab_tickets_finished_total{job="filalab",outcome="falhou"}[5m]))
  / clamp_min(sum(increase(filalab_tickets_finished_total{job="filalab"}[5m])), 1)
  > 0.20
)
and
(sum(increase(filalab_tickets_finished_total{job="filalab"}[5m])) >= 20)
```

Os histogramas separam latência HTTP, operações do banco e execução do worker. As métricas de negócio só avançam quando o banco confirma a gravação correspondente. Uma queda entre a gravação e a emissão do contador pode deixar uma diferença de uma ocorrência. Os labels usam categorias, formatos de rota e resultados limitados. O detalhamento por protocolo fica nos logs.

## Logs para Graylog

Cada evento da aplicação grava uma linha JSON em stdout, com horário UTC, severidade, serviço, host e nome do evento. Eventos da solicitação incluem `request_id`, `ticket_id`, categoria, cenário e tentativa. Os logs HTTP incluem a rota padronizada, o status e a duração. Probes, scrapes e arquivos estáticos ficam fora das estatísticas de tráfego HTTP de negócio.

Para a ingestão, escolha o coletor de stdout com parsing JSON ou defina `GRAYLOG_HOST` e `GRAYLOG_PORT` para usar o input GELF UDP. Usar os dois para a mesma origem duplica eventos no Graylog. O envio direto ocorre em segundo plano e mantém uma fila limitada. A métrica `filalab_graylog_dropped_total` conta descartes detectados no processo. UDP não confirma a entrega ao destino. [Formato GELF](https://go2docs.graylog.org/current/getting_in_log_data/gelf_format.html)

## Verificação

```bash
python -m unittest discover -s tests -v
```

Para incluir os testes com banco real, defina `MONGO_TEST_URI` com a URI de uma instância de testes e execute o mesmo comando. A suíte cria e remove um banco exclusivo com prefixo `filalab_test_` por teste de integração. Ela cobre concorrência de criação, recuperação de reserva e histórico de reprocessamento.

Para verificar a reconexão do painel e a retomada de lotes, execute `node --test tests/test_painel.cjs` com Node.js 22.

O código da aplicação está em `filalab/`. A interface fica em `templates/` e `static/` dentro desse pacote. O processamento está em `storage.py` e `worker.py`. As medições e a emissão de logs estão em `telemetry.py`.
