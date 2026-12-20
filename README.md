# Ingestão Moderna de Dados — MongoDB e Databricks

Pipeline parametrizada para ingerir as seis coleções do banco `sample_mflix` em uma camada Bronze no Databricks Free Edition. A solução preserva o documento de origem, registra metadados de ingestão e controla cargas full e incrementais com validação e idempotência.

Projeto desenvolvido para o [trabalho final de Ingestão Moderna de Dados](https://github.com/leivio/T4-INGESTAO-MODERNA-DADOS-/blob/main/trabalho_final_ingestao_moderna.md).

Horley Alfredo dos Santos -   2653532

## 1. Objetivo e escopo

O projeto implementa:

- Um componente de ingestão compartilhado pelas seis coleções, configurado por JSON.
- Cargas full para `users`, `theaters`, `sessions`, `movies` e `embedded_movies`.
- Carga incremental de `comments` pelo campo `date`, com bootstrap e watermark persistente.
- Landing em Volume do Unity Catalog e tabelas Bronze gerenciadas em Delta Lake.
- Registro de execuções, reconciliação, quarentena e preservação das versões observadas.

A origem utilizada é o endpoint MongoDB disponibilizado para a atividade, identificado logicamente como `mongodb_curso`. O enunciado apresenta MongoDB Atlas como referência; a conexão desta implementação utiliza a URI fornecida para o ambiente da disciplina, armazenada em segredo.

## 2. Arquitetura

```mermaid
flowchart TD
    M["MongoDB: sample_mflix"] --> P["PyMongo: filtro e cursor em lotes"]
    S["View: control_ingestion_state"] -->|watermark anterior| P
    P --> L["Landing: arquivos JSONL no Volume"]
    L --> V["Schema explícito e validações"]
    V -->|lote validado| B["Bronze: Delta append-only"]
    V -->|registros inválidos| Q["Quarentena: Delta"]
    B --> R["Reconciliação da publicação"]
    R --> C["Log Delta: control_ingestion_log"]
    Q --> C
    P -. falha .-> C
    C -->|execuções SUCCESS| S
```

1. A pipeline lê a configuração e recupera a URI pelo segredo.
2. Para o incremental, fixa a janela de leitura a partir da watermark anterior e da maior data válida observada.
3. O PyMongo percorre o cursor e grava os documentos em arquivos JSONL na Landing.
4. O Spark lê os envelopes com schema explícito, identifica problemas de qualidade e preserva registros inválidos em quarentena.
5. Um `MERGE` somente de inserção publica as versões inéditas na Bronze.
6. A reconciliação e o resultado são registrados no log. Somente um registro `SUCCESS` pode tornar uma nova watermark válida para a próxima execução.

### Tecnologias

| Componente | Uso |
| --- | --- |
| MongoDB | Banco de origem `sample_mflix` |
| Python e PyMongo `4.20.3` | Conexão, filtros, cursor e serialização BSON |
| Databricks Free Edition / Serverless | Execução dos notebooks e processamento Spark |
| PySpark e SQL | Leitura da Landing, validações, reconciliação e publicação |
| Unity Catalog | Catálogo, schemas, Volume, tabelas, view e segredo |
| Delta Lake | Bronze, quarentena e log de execuções |
| GitHub | Versionamento do código, configuração, documentação e evidências |

O uso de PyMongo para a extração permite conectar a origem a partir do Python do notebook. O Spark é utilizado na leitura dos arquivos e na publicação Delta. O Free Edition oferece execução serverless com cotas e restrições de saída de rede; a conectividade com a origem deve ser validada no workspace utilizado. [Limitações do Free Edition](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations)

## 3. Organização do repositório

```text
trabalho-ingestao-mflix/
├── config/
│   └── collections.example.json
├── src/
│   ├── __init__.py
│   ├── extract.py
│   ├── transform.py
│   ├── load.py
│   ├── control.py
│   ├── state.py
│   ├── watermark.py
│   └── pipeline.py
├── notebooks/
│   ├── 00_setup_secrets.py
│   ├── 01_setup_ambiente.py
│   ├── 02_exploracao.py
│   ├── 03_primeira_carga_full.py
│   ├── 03_executar_ingestao.py
│   ├── 03_2_atualiza_pipelines.py
│   ├── 04_validar_resultados.py
│   ├── 05_comments_incremental.py
│   └── 06_comments_com_novidades.py
├── docs/
│   ├── arquitetura.md
│   └── evidencias/
│       ├── log_controle_ingestao.csv
│       └── log_status_comments.csv
└── README.md
```

| Módulo | Responsabilidade |
| --- | --- |
| [extract.py](src/extract.py) | Extração por cursor, tentativas de leitura e escrita JSONL |
| [transform.py](src/transform.py) | Extended JSON canônico, identidade técnica e hash do documento |
| [load.py](src/load.py) | Schema explícito, qualidade, quarentena, Delta e reconciliação |
| [control.py](src/control.py) | Criação/evolução do log e registro das execuções |
| [state.py](src/state.py) | View de progresso e leitura da watermark persistida |
| [watermark.py](src/watermark.py) | Planejamento da janela incremental e tratamento de datas |
| [pipeline.py](src/pipeline.py) | Configuração, conexão e coordenação dos componentes |

Os arquivos `.py` em `notebooks/` são exports no formato de notebook do Databricks, identificados pelo cabeçalho `# Databricks notebook source` e pelos separadores de células. Devem ser importados ou abertos como notebooks no Databricks; dependem de `spark`, `dbutils` e do ambiente da plataforma.

Os notebooks de preparação e consulta são `00_setup_secrets.py`, `01_setup_ambiente.py`, `02_exploracao.py` e `04_validar_resultados.py`. O arquivo `03_executar_ingestao.py` lê e exibe a configuração; as cargas são executadas pelos notebooks específicos descritos na seção 5.

O notebook `03_2_atualiza_pipelines.py` é um utilitário de atualização dos módulos. Se uma mensagem dos notebooks solicitar o atualizador, utilizar esse arquivo. Ele não é uma etapa rotineira quando os módulos atuais já estão disponíveis em `src`.

O diagrama está na seção 2 deste README. O arquivo `docs/arquitetura.md` ainda está vazio. O registro `CONTRIBUICOES.md` deve ser criado com os nomes e as atividades reais dos participantes, conforme a seção 16.

## 4. Coleções e configuração

O arquivo [config/collections.example.json](config/collections.example.json) é a configuração efetivamente lida pelos notebooks.

| Coleção | Modo | Campo de watermark | Lote solicitado |
| --- | --- | --- | ---: |
| `users` | `full` | — | 500 |
| `theaters` | `full` | — | 500 |
| `sessions` | `full` | — | 500 |
| `movies` | `full` | — | 500 |
| `embedded_movies` | `full` | — | 100 |
| `comments` | `incremental` | `date` | 500 |

As opções específicas de cada coleção prevalecem sobre `defaults`. O banco, a coleção, o modo, o campo de watermark e o destino são resolvidos a partir dessa configuração.

Exemplo de uma entrada da lista `collections`:

```json
{
  "collection": "comments",
  "modo_carga": "incremental",
  "campo_watermark": "date",
  "lookback_seconds": 300,
  "destino": "t4_ingestao.bronze.sample_mflix_comments"
}
```

Principais parâmetros compartilhados:

| Parâmetro | Configuração adotada |
| --- | --- |
| `database` | `sample_mflix` |
| `source_path` | `mongodb_curso` |
| `landing_path` | `/Volumes/t4_ingestao/landing/landing_mflix` |
| `max_attempts` | 3 tentativas |
| `backoff_seconds` | 2 segundos, com crescimento exponencial |
| `max_file_size_mb` | Alvo de 32 MiB para rotação/estimativa de partições |
| `format` | `delta` |
| `partition_by` | `["_ingestion_date"]` |
| `lookback_seconds` de `comments` | 300 segundos |

O JSON contém somente a referência ao segredo: catálogo `t4_ingestao`, schema `segredos_ingestao` e chave `mongo_uri`. A URI autenticada fica no gerenciador de segredos do Databricks.

## 5. Preparação e execução

### 5.1. Pré-requisitos

- Workspace Databricks com Serverless e Unity Catalog disponíveis.
- Acesso de rede à instância MongoDB e permissão de leitura do banco de origem.
- Permissões para criar os objetos do projeto e escrever no Volume e nas tabelas.
- Código disponível no Workspace, preferencialmente em uma Git folder do repositório.

### 5.2. Preparar e verificar o segredo

Abrir [00_setup_secrets.py](notebooks/00_setup_secrets.py) no Databricks e preencher o widget `project_root` com a pasta do projeto no Workspace, que contém `config` e `src`.

O notebook lê a referência ao segredo em `config/collections.example.json` e prepara o catálogo e o schema com `IF NOT EXISTS`. O cadastro do valor é feito pela interface, separado do código:

1. Na barra lateral, abrir **Catalog** e acessar `t4_ingestao` → `segredos_ingestao`.
2. Se `mongo_uri` ainda não existir, selecionar **Create → Secret**.
3. Informar `mongo_uri` como nome e cadastrar a URI completa da origem no campo de valor da interface.
4. Voltar ao notebook e executar a célula de verificação. Ela lê o segredo sem imprimir o valor.

Se o segredo já estiver cadastrado, manter o valor existente e executar somente a preparação dos objetos e a verificação. A criação do schema, sozinha, não cria o segredo. A leitura utiliza:

```python
mongo_uri = dbutils.secrets.get(
    catalog="t4_ingestao",
    schema="segredos_ingestao",
    key="mongo_uri",
)
```

O notebook não cadastra a URI no código, não substitui um segredo existente e não executa a ingestão. A pipeline utiliza a mesma referência definida no JSON. A URI e outros valores de credenciais devem permanecer fora dos arquivos versionados. [Segredos no Unity Catalog](https://docs.databricks.com/aws/en/security/secrets/unity-catalog-secrets), [referência de dbutils.secrets](https://docs.databricks.com/aws/en/dev-tools/databricks-utils/#secrets-utility-dbutilssecrets)

### 5.3. Preparar o catálogo e o Volume

Em seguida, executar [01_setup_ambiente.py](notebooks/01_setup_ambiente.py). Os objetos de armazenamento são preparados com:

```sql
%sql
CREATE CATALOG IF NOT EXISTS t4_ingestao;

CREATE SCHEMA IF NOT EXISTS t4_ingestao.landing;
CREATE SCHEMA IF NOT EXISTS t4_ingestao.bronze;
CREATE SCHEMA IF NOT EXISTS t4_ingestao.segredos_ingestao;

CREATE VOLUME IF NOT EXISTS t4_ingestao.landing.landing_mflix;
```

Caso o workspace exija um catálogo existente, adequar os nomes no SQL e no JSON antes de executar os notebooks. As tabelas de dados, de quarentena e de controle são preparadas pela pipeline.

### 5.4. Preparar o notebook

Instalar a dependência no início da sessão:

```python
%pip install pymongo==4.20.3
```

Em outra célula, antes dos imports e da configuração:

```python
dbutils.library.restartPython()
```

Nos notebooks fornecidos, preencher `project_root` com o caminho absoluto da pasta do projeto no Workspace. Esse parâmetro localiza `src` e `config`; deve ser ajustado ao importar o projeto em outro workspace.

Para um notebook próprio, criar o parâmetro:

```python
dbutils.widgets.text("project_root", "", "Pasta do projeto no Workspace")
```

Após preencher o campo no topo do notebook, carregar o componente:

```python
import sys
from pathlib import Path

project_root = Path(dbutils.widgets.get("project_root").strip())
if not project_root.is_absolute():
    raise ValueError("Preencha project_root com o caminho absoluto do projeto.")

if str(project_root) not in sys.path:
    sys.path.insert(0, str(project_root))

from src.pipeline import read_config, run_collections

config = read_config(project_root / "config" / "collections.example.json")
```

Após preparar segredo e armazenamento, o notebook [02_exploracao.py](notebooks/02_exploracao.py) permite conferir a conexão, a existência das seis coleções, as contagens e os tipos observados. Uma coleção existente e vazia é diferente de uma coleção ausente: a primeira é aceita; a segunda gera erro.

### 5.5. Executar as cargas full

```python
resultados = run_collections(
    spark, dbutils, config,
    ["users", "theaters", "sessions", "movies", "embedded_movies"],
)
```

O notebook [03_primeira_carga_full.py](notebooks/03_primeira_carga_full.py) demonstra inicialmente `users` e sua repetição. O mesmo código atende às outras coleções full.

Full significa leitura integral da coleção. A publicação acrescenta somente versões que ainda não existem na Bronze.

### 5.6. Executar o incremental

```python
resultado = run_collections(spark, dbutils, config, ["comments"])[0]
```

O notebook [05_comments_incremental.py](notebooks/05_comments_incremental.py) executa a carga inicial e a repetição.

Na primeira execução, sem estado anterior, `comments` realiza o bootstrap. Nas seguintes, utiliza o marcador já persistido. Reiniciar o Python ou fechar o notebook preserva o progresso armazenado no log Delta.

#### Teste opcional com um comentário novo

O notebook [06_comments_com_novidades.py](notebooks/06_comments_com_novidades.py) contém uma célula que **escreve um comentário de teste na origem** com `update_one(..., upsert=True)` e `$setOnInsert`. Essa preparação exige permissão de escrita no MongoDB e deve ser utilizada apenas no ambiente da atividade em que a escrita de teste seja permitida.

Para demonstrar a novidade:

1. Concluir o bootstrap de `comments` pelo notebook 05.
2. No notebook 06, carregar a configuração e executar a célula que prepara o comentário de teste. Ela utiliza um `_id` fixo e uma BSON Date um milissegundo posterior à watermark lida.
3. Executar a chamada de `run_collections` que aparece **depois** da célula de inserção e consultar seu log.

O arquivo também possui uma ingestão preliminar antes da preparação do comentário; ela não é a execução que comprova a novidade inserida depois. A descrição inicial desse notebook deve ser interpretada conforme o comportamento explicado aqui: ele inclui a escrita de teste.

O `_id` fixo e `$setOnInsert` preservam o comentário se ele já existir. Repetir o teste pode inserir zero documentos e produzir zero novas versões; o número de novas versões depende também de outras alterações na origem. A leitura incremental de documentos já disponibilizados por outra fonte não exige executar essa célula de escrita.

### 5.7. Consultar o resultado

```sql
%sql
SELECT
    _ingestion_id, collection, load_type, is_bootstrap,
    watermark_inicial, watermark_final,
    qtd_lida_origem, qtd_gravada_destino,
    qtd_ja_existente_destino, status, mensagem_erro
FROM t4_ingestao.bronze.control_ingestion_log
ORDER BY start_time DESC;
```

```sql
%sql
SELECT *
FROM t4_ingestao.bronze.control_ingestion_state;
```

## 6. Organização da Landing e da Bronze

Cada execução recebe um UUID e escreve arquivos em uma pasta própria:

```text
/Volumes/t4_ingestao/landing/landing_mflix/
└── sample_mflix/
    └── <colecao>/
        └── <ingestion_id>/
            └── attempt-<numero>-<uuid>/
                └── part-00000.jsonl
```

Uma tentativa de leitura interrompida permanece isolada. Somente os arquivos de uma tentativa concluída são entregues à etapa de publicação.

As tabelas gerenciadas seguem o padrão:

```text
t4_ingestao.bronze.sample_mflix_users
t4_ingestao.bronze.sample_mflix_theaters
t4_ingestao.bronze.sample_mflix_sessions
t4_ingestao.bronze.sample_mflix_movies
t4_ingestao.bronze.sample_mflix_embedded_movies
t4_ingestao.bronze.sample_mflix_comments
```

Cada destino possui uma tabela de quarentena com o sufixo `_quarantine`. As tabelas de dados são particionadas por `_ingestion_date`, correspondente à chegada ao lake em UTC. O ano de lançamento do filme e as datas da origem permanecem no documento original.

## 7. Fidelidade, schema e metadados

O documento inteiro é serializado em `payload` usando Extended JSON canônico. Essa representação preserva estruturas aninhadas, arrays e informações de tipos BSON, como `ObjectId`, datas e tipos numéricos. [Extended JSON no PyMongo](https://www.mongodb.com/docs/languages/python/pymongo-driver/current/data-formats/extended-json/)

| Coluna | Tipo | Finalidade |
| --- | --- | --- |
| `_source_id` | STRING | `_id` em Extended JSON canônico, preservando o tipo da chave |
| `payload` | STRING | Documento completo da origem |
| `_payload_hash` | STRING | SHA-256 da representação canônica do documento |
| `_ingestion_id` | STRING | UUID da execução que gravou a versão |
| `_ingestion_timestamp` | TIMESTAMP | Momento da publicação em UTC |
| `_source_path` | STRING | Origem lógica, banco e coleção |
| `_load_type` | STRING | Modo configurado: `full` ou `incremental` |
| `_ingestion_date` | DATE | Data UTC utilizada na partição |
| `_schema_version` | STRING | Versão do envelope técnico |
| `_rescued_data` | STRING | Linha do envelope que não pôde ser interpretada |
| `_quarantine_reason` | STRING | Motivo da quarentena |
| `_quarantined_at` | TIMESTAMP | Momento da marcação de quarentena |

### Estratégia de schema drift

O envelope técnico tem schema explícito. Mudanças nos campos de negócio ficam contidas no `payload`: um campo novo, ausente ou com tipo diferente continua preservado, sem exigir uma alteração da tabela Bronze.

Essa escolha reduz a dependência de inferência e de evolução frequente das colunas da Bronze. Como contrapartida, a futura Silver deverá interpretar o Extended JSON, tratar representações como `$oid`, `$date` e `$numberInt`, definir tipos e validar conversões. A análise dos campos de negócio exige esse processamento adicional.

Erros do envelope são preservados em `_rescued_data`; problemas de chave e de data incremental recebem motivo de quarentena. A tipagem de negócio, normalizações e agregações ficam fora do escopo desta Bronze.

## 8. Idempotência e histórico

A identidade de uma versão é o par:

```text
(_source_id, _payload_hash)
```

O hash cobre somente o documento da origem. UUID e timestamps da ingestão ficam fora do cálculo. A representação canônica ordena chaves de objetos e mantém a ordem dos arrays.

A publicação utiliza `MERGE` exclusivamente com `WHEN NOT MATCHED THEN INSERT`, e as tabelas são configuradas como append-only. [MERGE no Delta Lake](https://docs.databricks.com/aws/en/delta/merge)

- Um documento com chave e conteúdo já existentes gera zero novas linhas.
- Uma chave inédita gera uma nova linha.
- Conteúdo diferente para a mesma chave gera outra versão.

Cada versão mantém o `_ingestion_id` da execução que a gravou pela primeira vez. As releituras continuam rastreáveis pelos arquivos da Landing e pelos logs de cada execução.

O histórico guarda versões distintas observadas. Uma sequência de conteúdo A → B → A reutiliza a versão A já armazenada. Para reconstruir todas as ocorrências e sua ordem, seriam necessários snapshots/manifestos de execução ou uma estratégia de eventos; ordenar somente o timestamp da Bronze não representa essa sequência completa.

## 9. Incremental e watermark

O campo `comments.date` deve ser uma BSON Date escalar. A janela utiliza:

```text
limite superior = maior valor entre watermark anterior e maior data válida observada
limite inferior = watermark anterior - 300 segundos
```

Os limites são inclusivos. O bootstrap não aplica limite inferior e captura o universo elegível até o limite superior planejado. Esse limite fica fixo durante as tentativas da mesma execução.

A sobreposição absorve empates e parte dos atrasos. Documentos com datas posteriores ao limite ficam para a execução seguinte. Documentos com datas inválidas são buscados também, para preservação e tratamento, em vez de desaparecerem do filtro.

### Persistência do progresso

A watermark é persistida no log Delta. A view `control_ingestion_state` seleciona a maior watermark válida de registros incrementais `SUCCESS`, usando a identidade:

```text
source_path + database + collection + destino + campo_watermark
```

O campo JSON `state_table` aponta para essa **view**, derivada do log. A gravação do `SUCCESS`, após a validação, é o registro de progresso. Isso evita manter duas cópias independentes do marcador.

Em `FAILED` ou `PARTIAL`, a watermark final permanece igual à inicial; o limite tentado aparece em `watermark_planejada`. Se os dados forem publicados e a gravação do log falhar, a próxima execução relê a janela e a idempotência protege as versões já gravadas.

### Backfill

Uma releitura completa do universo elegível pode ser solicitada mantendo o modo incremental no JSON:

```python
run_collections(
    spark, dbutils, config,
    ["comments"],
    force_bootstrap=True,
)
```

O backfill preserva as versões anteriores e mantém o marcador monotônico. É útil para investigar dados atrasados ou alterações antigas fora da janela.

## 10. Eficiência e uso de recursos

| Técnica aplicada | Justificativa |
| --- | --- |
| Cursor com lote solicitado de 500 documentos, ou 100 em `embedded_movies` | Controla a transferência por lote e reduz a pressão dos documentos largos |
| Serialização documento a documento | Evita reunir a coleção inteira em memória com `list(cursor)`, `collect()` ou `toPandas()` |
| Reuso de um `MongoClient` na seleção de coleções | Reaproveita o pool e fecha a conexão ao terminar |
| Retry de rede com backoff | Até três tentativas, com esperas de 2 e 4 segundos, preservando tentativas parciais separadamente |
| Execução sequencial das coleções | Limita a pressão simultânea sobre a origem e simplifica o controle de progresso |
| Rotação de arquivos e estimativa de partições | Usa um alvo de 32 MiB para reduzir fragmentação e orientar a publicação |
| Filtro incremental na origem | Transfere a janela selecionada e mantém o documento completo no payload |

Os 32 MiB são um alvo de rotação, não um limite absoluto: um documento individual maior permanece inteiro. O número final de arquivos Delta também depende do processamento da plataforma. Leituras escalares de controle, como watermark e agregados de qualidade, retornam apenas pequenos resultados ao driver.

## 11. Qualidade e reconciliação

A configuração adota tolerância de **0%** para chaves nulas, duplicidades de chave dentro do lote e divergências de contagem. A validação de datas do incremental e de envelopes inválidos também exige revisão quando encontra problemas.

São registrados separadamente:

- Quantidade esperada na consulta da origem e quantidade efetivamente lida.
- Novas versões inseridas, versões já existentes e versões reconciliadas no destino.
- Linhas históricas da Bronze e quantidade de IDs únicos.
- Quantidade acumulada elegível na origem, percentual de divergência e quarentena.

Em um lote válido e reconciliado:

```text
versões esperadas = novas versões + versões já existentes
```

No incremental, o acumulado da origem utiliza o mesmo limite superior planejado, sem limite inferior. Ele é comparado aos IDs únicos da Bronze, sem somar várias versões da mesma chave.

Registros inválidos são preservados na Landing e encaminhados à quarentena com motivo. Violações detectadas antes da publicação podem bloquear o lote. A reconciliação posterior ao `MERGE` também pode produzir `PARTIAL`; nesse caso, versões já publicadas permanecem na Bronze e o marcador não avança.

## 12. Controle e observabilidade

A tabela `t4_ingestao.bronze.control_ingestion_log` registra uma linha por execução de coleção, incluindo:

| Grupo | Campos principais |
| --- | --- |
| Identificação | `_ingestion_id`, `database`, `collection`, `destino`, `source_path`, `load_type` |
| Incremental | `campo_watermark`, `is_bootstrap`, `watermark_inicial`, `watermark_final`, `watermark_planejada` |
| Volume | `qtd_lida_origem`, `qtd_gravada_destino`, `qtd_ja_existente_destino`, `qtd_reconciliada_destino` |
| Acumulado e qualidade | `qtd_acumulada_origem`, `qtd_acumulada_destino`, `qtd_ids_unicos_destino`, percentuais e `qtd_quarentena` |
| Execução | `start_time`, `end_time`, `duracao_seg`, `tentativas_extracao`, `extraction_path` |
| Resultado | `status`, `mensagem_erro` |

Os marcadores no log são textos ISO em UTC; a view de estado os interpreta como timestamp. As mensagens de erro passam por sanitização para remover strings de conexão e padrões de credenciais.

Nas execuções full antigas das evidências, `qtd_acumulada_origem` e `perc_divergencia_acumulada` estão nulos porque foram adicionados em uma evolução posterior do log. Esses nulos indicam ausência da medição registrada nesses campos, não uma divergência medida. As contagens esperadas, lidas e reconciliadas dessas execuções permanecem disponíveis. Nas quatro execuções incrementais de `comments`, os campos de reconciliação acumulada estão preenchidos.

| Status | Interpretação |
| --- | --- |
| `SUCCESS` | Execução concluída e validada; watermark final elegível para a próxima execução |
| `PARTIAL` | Qualidade ou reconciliação requer revisão; podem existir dados já publicados ou em quarentena |
| `FAILED` | Falha de execução ou integridade identificada; consultar mensagem e Landing |

## 13. Evidências de execução

As evidências entregues são os dois arquivos CSV em [docs/evidencias/](docs/evidencias/):

- [log_controle_ingestao.csv](docs/evidencias/log_controle_ingestao.csv): log completo das dez execuções.
- [log_status_comments.csv](docs/evidencias/log_status_comments.csv): seleção dos principais campos das quatro execuções de `comments`.

O log completo contém **10 execuções `SUCCESS`**, cobrindo as seis coleções. Os registros resumidos de `comments` coincidem com as mesmas execuções do CSV completo.

| Coleção / cenário | Lidos | Novas versões gravadas | Acumulado no destino |
| --- | ---: | ---: | ---: |
| `users` — carga inicial | 185 | 185 | 185 |
| `users` — repetição | 185 | 0 | 185 |
| `theaters` — carga full | 1.564 | 1.564 | 1.564 |
| `sessions` — carga full | 1 | 1 | 1 |
| `movies` — carga full | 23.539 | 23.539 | 23.539 |
| `embedded_movies` — carga full | 1.500 | 1.500 | 1.500 |
| `comments` — bootstrap | 50.333 | 50.333 | 50.333 |
| `comments` — incremental sem novidades | 3 | 0 | 50.333 |
| `comments` — segunda execução sem novidades | 3 | 0 | 50.333 |
| `comments` — incremental com novidade | 4 | 1 | 50.334 |

A soma do último acumulado de cada coleção é **77.123 registros**, sem somar novamente as releituras. A repetição de `users` e as execuções de `comments` sem novidades demonstram idempotência nos cenários registrados.

Os três cenários obrigatórios de `comments` podem ser localizados pelos seguintes IDs:

| Cenário | `_ingestion_id` |
| --- | --- |
| Carga inicial | `26a7960b-8c59-4bbc-a415-1234f553e65a` |
| Incremental sem novidades | `4db8c8f4-eb2c-408e-82b9-400ac169d0f8` |
| Incremental com novidade | `07c0eb6c-5fc1-41ef-b787-3037fd0ae203` |

No bootstrap, a watermark final foi `2026-12-19T21:06:24.101000Z`. Nas duas execuções sem novidades, permaneceu igual. Os três documentos relidos já existiam no destino e são compatíveis com a janela de sobreposição.

Na execução com novidade, foram lidos quatro documentos: três já existentes e um novo. A watermark avançou para `2026-12-19T21:06:24.102000Z`, um milissegundo à frente, e o acumulado passou para 50.334. Origem acumulada e IDs únicos no destino coincidiram, com divergência acumulada de 0%.

Em todas as linhas exportadas, quantidade esperada, lida e reconciliada coincidem; novas versões mais versões já existentes correspondem ao total reconciliado. Os percentuais registrados de chave nula, duplicidade de lote e divergência por execução são zero, assim como a quantidade em quarentena. Esses resultados descrevem os logs exportados; não substituem uma nova consulta ao estado atual da origem.

## 14. Limitações conhecidas

- **Incremental por data:** alterações em documentos antigos sem atualização de `date` podem ficar fora da janela e exigir backfill.
- **Atrasos:** a sobreposição de cinco minutos não cobre atrasos arbitrários. Novas chaves antigas podem aparecer como divergência acumulada.
- **Exclusões:** a Bronze mantém o histórico; exclusões na origem podem gerar divergência de contagem para investigação. A solução não implementa CDC.
- **Contagens:** totais iguais não comprovam igualdade de conjuntos quando inclusões e exclusões se compensam.
- **Consistência da origem:** planejamento, contagem e cursor são consultas separadas, sem snapshot transacional compartilhado.
- **Concorrência:** executar a mesma coleção sequencialmente; a escolha da maior watermark não substitui coordenação entre execuções simultâneas.
- **Histórico:** a política representa versões distintas observadas, com a limitação A → B → A descrita na seção de idempotência.
- **Escala:** a extração acontece no Python do notebook; volumes maiores podem exigir uma estratégia distribuída ou outra ferramenta de ingestão.
- **Armazenamento:** a Landing conserva execuções e tentativas. Uma política automatizada de retenção fica como evolução operacional.
- **Camadas e operação:** Silver, Gold, CDC e orquestração agendada ficam como evoluções além da ingestão implementada.

## 15. Correspondência com os requisitos

| Requisito | Implementação |
| --- | --- |
| R1 | JSON externo, componente genérico e módulos com responsabilidades definidas |
| R2 | Cursor, serialização limitada, pool, retry e controle de arquivos/execução |
| R3 | Full, incremental com watermark persistente e publicação idempotente |
| R4 | Metadados técnicos presentes em cada versão Bronze |
| R5 | Log Delta com identificação, volumes, tempos, marcadores e resultado |
| R6 | Delta append-only, documento completo e partição por data de ingestão |
| R7 | Payload canônico, schema explícito do envelope e quarentena |
| R8 | Validações por execução e reconciliação acumulada documentadas |

