# Ingestão Moderna de Dados — MongoDB e Databricks

**Aluno:** Horley Alfredo dos Santos  
**Matrícula:** 2653532

O projeto realiza a ingestão das seis coleções do banco `sample_mflix` em tabelas Bronze no Databricks Free Edition. Uma configuração JSON define as cargas full e incrementais, os destinos e os parâmetros de extração. Os documentos são preservados com metadados de origem, e cada execução gera um registro de controle.

[Enunciado do trabalho](https://github.com/leivio/T4-INGESTAO-MODERNA-DADOS-/blob/main/trabalho_final_ingestao_moderna.md)

## 1. Coleções e modos de carga

| Coleção | Modo | Campo incremental | Documentos por lote solicitado |
|---|---|---|---:|
| `users` | Full | — | 500 |
| `theaters` | Full | — | 500 |
| `sessions` | Full | — | 500 |
| `movies` | Full | — | 500 |
| `embedded_movies` | Full | — | 100 |
| `comments` | Incremental | `date` | 500 |

As cargas full percorrem toda a coleção e publicam apenas versões ainda ausentes na Bronze. Em `comments`, a primeira execução faz a carga inicial; as seguintes usam a watermark salva no controle.

A origem é a instância MongoDB disponibilizada para a disciplina, identificada na configuração como `mongodb_curso`. A URI de conexão fica no gerenciador de segredos do Databricks.

## 2. Arquitetura

```mermaid
flowchart TD
    M["MongoDB: sample_mflix"] --> E["PyMongo: consulta e cursor em lotes"]
    S["View: control_ingestion_state"] -->|watermark anterior| E
    E --> L["Landing: arquivos JSONL no Volume"]
    L --> V["Spark: leitura e validações"]
    V -->|dados válidos| B["Bronze: Delta append-only"]
    V -->|dados inválidos| Q["Quarentena: Delta"]
    B --> R["Reconciliação"]
    R --> C["Log: control_ingestion_log"]
    Q --> C
    E -. falha .-> C
    C -->|execuções SUCCESS| S
```

O PyMongo extrai os documentos e grava arquivos JSONL em um Volume do Unity Catalog. O Spark lê esses arquivos, valida os registros e publica as versões novas em tabelas Delta. O log reúne contagens, tempos, marcadores e status. O progresso incremental é recuperado dos registros `SUCCESS`.

| Tecnologia | Uso no projeto |
|---|---|
| MongoDB | Banco de origem |
| Python e PyMongo `4.20.3` | Extração, conexão e serialização BSON |
| Databricks Free Edition / Serverless | Execução dos notebooks e processamento Spark |
| PySpark e SQL | Validação, reconciliação e gravação |
| Unity Catalog | Catálogo, schemas, Volume, tabelas, view e segredo |
| Delta Lake | Bronze, quarentena e log |
| GitHub | Código, documentação e evidências |

## 3. Organização do projeto

Os principais arquivos utilizados na execução são:

```text
.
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
│   └── evidencias/
│       ├── log_controle_ingestao.csv
│       └── log_status_comments.csv
└── README.md
```

Os arquivos `.py` de `notebooks/` estão no formato de notebook do Databricks, com o cabeçalho `# Databricks notebook source` e separadores de células. Sua execução depende de `spark` e `dbutils`.

| Módulo | Responsabilidade |
|---|---|
| [extract.py](src/extract.py) | Cursor MongoDB, tentativas de extração e arquivos JSONL |
| [transform.py](src/transform.py) | Serialização do documento, identidade técnica e hash |
| [load.py](src/load.py) | Schema de leitura, qualidade, quarentena, publicação e reconciliação |
| [control.py](src/control.py) | Criação e evolução do log de execuções |
| [state.py](src/state.py) | View de estado e recuperação da watermark |
| [watermark.py](src/watermark.py) | Janela incremental e validação das datas |
| [pipeline.py](src/pipeline.py) | Configuração e coordenação das etapas |

O notebook `03_executar_ingestao.py` consulta a configuração. As cargas são executadas pelos notebooks `03_primeira_carga_full.py`, `05_comments_incremental.py` e `06_comments_com_novidades.py`. O notebook `03_2_atualiza_pipelines.py` permite atualizar os módulos de `src` em um projeto existente.

## 4. Configuração

O arquivo [config/collections.example.json](config/collections.example.json) define a origem, os destinos, as opções de extração e os limites de qualidade. As opções de uma coleção prevalecem sobre os valores de `defaults`.

| Parâmetro | Valor utilizado |
|---|---|
| Banco | `sample_mflix` |
| Origem lógica | `mongodb_curso` |
| Landing | `/Volumes/t4_ingestao/landing/landing_mflix` |
| Log | `t4_ingestao.bronze.control_ingestion_log` |
| View de estado | `t4_ingestao.bronze.control_ingestion_state` |
| Tentativas de extração | 3 |
| Backoff inicial | 2 segundos |
| Alvo de tamanho dos arquivos | 32 MiB |
| Formato da Bronze | Delta |
| Partição | `_ingestion_date` |
| Sobreposição incremental | 300 segundos |

Exemplo da configuração de uma coleção:

```json
{
  "collection": "comments",
  "modo_carga": "incremental",
  "campo_watermark": "date",
  "lookback_seconds": 300,
  "destino": "t4_ingestao.bronze.sample_mflix_comments"
}
```

O JSON armazena somente a referência ao segredo:

```json
{
  "secret": {
    "catalog": "t4_ingestao",
    "schema": "segredos_ingestao",
    "key": "mongo_uri"
  }
}
```

Os exemplos mostram trechos do arquivo. A configuração completa contém as seis coleções e é compartilhada pelos notebooks.

## 5. Preparação e execução

### Ambiente

A execução exige um workspace com Serverless e Unity Catalog, acesso de rede ao MongoDB e permissões para ler a origem e gravar os objetos do projeto. As cotas e restrições do ambiente estão descritas nas [limitações do Free Edition](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations).

O parâmetro `project_root`, disponível nos notebooks, deve apontar para a pasta do projeto no Workspace. Essa pasta contém `config` e `src`.

### Segredo de conexão

O notebook [00_setup_secrets.py](notebooks/00_setup_secrets.py) lê a referência do JSON, prepara o catálogo e o schema e verifica a leitura do segredo.

O valor é cadastrado pela interface do Databricks:

1. Acessar **Catalog → t4_ingestao → segredos_ingestao**.
2. Selecionar **Create → Secret**, caso a chave ainda não exista.
3. Informar `mongo_uri` como nome e a URI completa no campo de valor.
4. Executar a verificação do notebook.

Um segredo já configurado pode ser reutilizado. A pipeline recupera o valor com:

```python
mongo_uri = dbutils.secrets.get(
    catalog="t4_ingestao",
    schema="segredos_ingestao",
    key="mongo_uri",
)
```

A URI permanece fora dos arquivos versionados e não é exibida na verificação. [Referência de segredos no Unity Catalog](https://docs.databricks.com/aws/en/security/secrets/unity-catalog-secrets)

### Catálogo e Volume

O notebook [01_setup_ambiente.py](notebooks/01_setup_ambiente.py) prepara os objetos de armazenamento:

```sql
%sql
CREATE CATALOG IF NOT EXISTS t4_ingestao;
CREATE SCHEMA IF NOT EXISTS t4_ingestao.landing;
CREATE SCHEMA IF NOT EXISTS t4_ingestao.bronze;
CREATE SCHEMA IF NOT EXISTS t4_ingestao.segredos_ingestao;
CREATE VOLUME IF NOT EXISTS t4_ingestao.landing.landing_mflix;
```

Se forem utilizados outros nomes, eles também precisam ser ajustados no JSON. As tabelas de dados, de controle e de quarentena são preparadas pela pipeline.

### Dependências e conexão

No início da sessão, instalar o PyMongo:

```python
%pip install pymongo==4.20.3
```

Em uma célula separada, antes dos imports:

```python
dbutils.library.restartPython()
```

O notebook [02_exploracao.py](notebooks/02_exploracao.py) verifica a conexão, a existência das coleções e suas contagens. Uma coleção existente e vazia é aceita; uma coleção ausente gera erro.

### Carregamento da configuração

Para executar a pipeline em um notebook próprio, criar o widget abaixo e preencher o caminho do projeto no topo do notebook:

```python
dbutils.widgets.text("project_root", "", "Pasta do projeto no Workspace")
```

Em outra célula:

```python
import sys
from pathlib import Path

project_root = Path(dbutils.widgets.get("project_root").strip())
if not project_root.is_absolute():
    raise ValueError("Informe o caminho absoluto do projeto em project_root.")

if str(project_root) not in sys.path:
    sys.path.insert(0, str(project_root))

from src.pipeline import read_config, run_collections

config = read_config(project_root / "config" / "collections.example.json")
```

### Cargas full

O notebook [03_primeira_carga_full.py](notebooks/03_primeira_carga_full.py) apresenta a carga de `users` e sua repetição. A mesma função atende às cinco coleções configuradas como full:

```python
resultados = run_collections(
    spark, dbutils, config,
    ["users", "theaters", "sessions", "movies", "embedded_movies"],
)
```

### Carga incremental

O notebook [05_comments_incremental.py](notebooks/05_comments_incremental.py) executa `comments` e repete a leitura para verificar o comportamento sem novidades:

```python
resultado = run_collections(spark, dbutils, config, ["comments"])[0]
```

Sem watermark anterior, a execução faz o bootstrap. Quando já existe progresso registrado, a leitura utiliza a janela incremental. O progresso fica no log Delta e é preservado entre sessões do notebook.

### Teste com um comentário novo

O notebook [06_comments_com_novidades.py](notebooks/06_comments_com_novidades.py) inclui a inserção de um comentário de teste no MongoDB. Essa etapa requer permissão de escrita no ambiente da atividade.

Depois do bootstrap de `comments`, carregar a configuração, executar a célula com `update_one(..., upsert=True)` e realizar a ingestão que aparece após essa célula. A ingestão anterior à inserção serve como consulta preliminar.

O teste usa um `_id` fixo, `$setOnInsert` e uma data BSON um milissegundo posterior à watermark. Se o documento já existir, a repetição preserva seu conteúdo e pode resultar em zero novas gravações.

## 6. Landing e tabelas Bronze

Os arquivos da Landing são separados por coleção, execução e tentativa:

```text
/Volumes/t4_ingestao/landing/landing_mflix/
└── sample_mflix/
    └── <colecao>/
        └── <ingestion_id>/
            └── attempt-<numero>-<uuid>/
                └── part-00000.jsonl
```

Uma tentativa interrompida permanece isolada. A publicação usa somente os arquivos de uma tentativa concluída.

As tabelas seguem o padrão `t4_ingestao.bronze.sample_mflix_<colecao>`. Cada destino possui uma tabela de quarentena com sufixo `_quarantine`.

A Bronze utiliza Delta Lake, com propriedade append-only e partição por `_ingestion_date`. Essa coluna representa a chegada ao lake em UTC. Datas e demais campos de negócio permanecem no documento original.

## 7. Documento de origem e metadados

O documento completo é armazenado na coluna `payload` como Extended JSON canônico. O formato preserva campos aninhados, arrays e tipos BSON, incluindo `ObjectId`, datas e tipos numéricos. [Extended JSON no PyMongo](https://www.mongodb.com/docs/languages/python/pymongo-driver/current/data-formats/extended-json/)

| Coluna | Tipo | Conteúdo |
|---|---|---|
| `_source_id` | STRING | `_id` serializado, com preservação do tipo |
| `payload` | STRING | Documento completo da origem |
| `_payload_hash` | STRING | SHA-256 da representação canônica do documento |
| `_ingestion_id` | STRING | UUID da execução que publicou a versão |
| `_ingestion_timestamp` | TIMESTAMP | Momento da publicação em UTC |
| `_source_path` | STRING | Identificação da origem, banco e coleção |
| `_load_type` | STRING | `full` ou `incremental` |
| `_ingestion_date` | DATE | Data UTC da ingestão, usada na partição |
| `_schema_version` | STRING | Versão do envelope técnico |
| `_rescued_data` | STRING | Linha que não pôde ser interpretada |
| `_quarantine_reason` | STRING | Motivo da quarentena |
| `_quarantined_at` | TIMESTAMP | Momento da marcação de quarentena |

### Mudanças de schema

O envelope técnico tem schema explícito. Os campos de negócio ficam dentro do `payload`, permitindo preservar campos novos, ausentes ou com tipos diferentes sem alterar as colunas da Bronze a cada mudança da origem.

Essa decisão reduz a dependência de inferência. A contrapartida fica para uma futura camada Silver, que deverá interpretar o Extended JSON, definir tipos e tratar representações como `$oid`, `$date` e `$numberInt`.

Registros com problemas no envelope, na chave ou na data incremental são preservados na Landing e encaminhados à quarentena com a identificação do motivo.

## 8. Idempotência e histórico

A identidade de uma versão é formada por:

```text
(_source_id, _payload_hash)
```

O hash considera somente o documento de origem. UUID e timestamps de ingestão ficam fora do cálculo. As chaves dos objetos são ordenadas na serialização; a ordem dos arrays é mantida.

A publicação utiliza `MERGE` com `WHEN NOT MATCHED THEN INSERT`. Assim:

- Uma chave com conteúdo já armazenado não gera outra linha.
- Uma chave nova gera uma inserção.
- Um conteúdo diferente para uma chave existente gera uma nova versão.

Cada versão mantém o identificador da execução que a gravou pela primeira vez. As releituras ficam registradas na Landing e no log.

O histórico guarda versões distintas observadas. Na sequência A → B → A, a versão A já existente é reutilizada. Portanto, o timestamp da Bronze não permite reconstruir sozinho todas as ocorrências dessa sequência. Esse nível de histórico exigiria snapshots, manifestos por execução ou captura de eventos.

A operação está descrita na [referência de MERGE no Delta Lake](https://docs.databricks.com/aws/en/delta/merge).

## 9. Watermark e recuperação do progresso

O incremental de `comments` utiliza o campo `date`, que deve conter uma BSON Date escalar. A janela é definida por:

```text
limite superior = maior valor entre a watermark anterior e a maior data válida observada
limite inferior = watermark anterior - 300 segundos
```

Os limites são inclusivos. No bootstrap, não há limite inferior. O limite superior planejado permanece fixo durante as tentativas da mesma execução.

A sobreposição de cinco minutos permite reler documentos recentes e absorver parte dos atrasos. Datas posteriores ao limite superior ficam para a próxima execução. Documentos com datas inválidas também são buscados para tratamento e preservação.

A watermark é persistida no log Delta. A view `control_ingestion_state` recupera a maior watermark válida de execuções incrementais `SUCCESS`, considerando:

```text
source_path + database + collection + destino + campo_watermark
```

Embora a configuração use o nome `state_table`, esse parâmetro aponta para uma view. O registro `SUCCESS` no log confirma o progresso da execução.

Em `FAILED` ou `PARTIAL`, a watermark final permanece igual à inicial. O limite tentado fica registrado em `watermark_planejada`. Se a publicação terminar e a gravação do log falhar, a próxima execução relê a janela e identifica as versões já existentes.

### Releitura completa

Para recuperar alterações antigas ou dados fora da janela, é possível executar um backfill:

```python
run_collections(
    spark, dbutils, config,
    ["comments"],
    force_bootstrap=True,
)
```

O modo permanece incremental no JSON. A releitura preserva as versões anteriores e não reduz a watermark já confirmada.

## 10. Uso de recursos

| Prática | Aplicação e motivo |
|---|---|
| Cursor em lotes | Solicita 500 documentos por lote; em `embedded_movies`, usa 100 para reduzir a pressão dos documentos com embeddings. |
| Serialização por documento | Evita carregar a coleção inteira em uma lista ou usar `collect()` e `toPandas()` sobre o conjunto completo. |
| Reuso da conexão | Um `MongoClient` atende à seleção de coleções e reaproveita o pool de conexões. |
| Retry com backoff | Até três tentativas de extração, com esperas de 2 e 4 segundos nas falhas de rede. |
| Execução sequencial | Limita consultas simultâneas ao banco de origem e o consumo do ambiente de execução. |
| Rotação de arquivos | Utiliza alvo de 32 MiB e estimativa de partições para orientar a gravação. |
| Filtro na origem | A consulta incremental restringe a janela transferida, mantendo o documento completo. |

O alvo de 32 MiB não é um limite absoluto: um documento maior permanece inteiro. A quantidade final de arquivos Delta também depende do processamento da plataforma. Watermark e métricas agregadas retornam apenas pequenos resultados ao driver.

## 11. Qualidade e reconciliação

Os limites configurados são de **0%** para chaves nulas, duplicidade de `_source_id` dentro do lote e divergência de contagem.

A validação distingue:

- Quantidade esperada pela consulta e quantidade efetivamente extraída.
- Versões novas, versões já existentes e total reconciliado no destino.
- Total de versões armazenadas e quantidade de IDs únicos.
- Quantidade acumulada elegível na origem e divergência acumulada.

Em um lote válido:

```text
quantidade esperada = versões novas + versões já existentes
```

No incremental, a contagem acumulada da origem considera o mesmo limite superior da extração, sem limite inferior. A comparação usa os IDs únicos do destino para não contar várias versões da mesma chave como documentos diferentes.

Violações de qualidade detectadas antes da publicação podem bloquear o lote. Uma divergência encontrada após o `MERGE` pode produzir `PARTIAL` mesmo com versões já publicadas. Nessa situação, os dados permanecem na Bronze e a watermark não avança.

## 12. Log de execuções

A tabela `t4_ingestao.bronze.control_ingestion_log` registra uma execução por coleção.

| Grupo | Campos principais |
|---|---|
| Identificação | `_ingestion_id`, `database`, `collection`, `destino`, `source_path`, `load_type` |
| Incremental | `campo_watermark`, `is_bootstrap`, `watermark_inicial`, `watermark_final`, `watermark_planejada` |
| Contagens | `qtd_esperada_origem`, `qtd_lida_origem`, `qtd_gravada_destino`, `qtd_ja_existente_destino`, `qtd_reconciliada_destino` |
| Acumulado | `qtd_acumulada_origem`, `qtd_acumulada_destino`, `qtd_ids_unicos_destino` |
| Qualidade | `perc_chave_nula`, `perc_duplicidade_lote`, `perc_divergencia_contagem`, `perc_divergencia_acumulada`, `qtd_quarentena` |
| Execução | `start_time`, `end_time`, `duracao_seg`, `tentativas_extracao`, `extraction_path` |
| Resultado | `status`, `mensagem_erro` |

Os marcadores são registrados em texto ISO UTC e interpretados como timestamp pela view de estado. As mensagens de erro passam por sanitização de strings de conexão e padrões de credenciais.

| Status | Significado |
|---|---|
| `SUCCESS` | Execução concluída e validada; a watermark pode ser usada na próxima carga. |
| `PARTIAL` | Qualidade ou reconciliação exige revisão; podem existir dados publicados ou em quarentena. |
| `FAILED` | A execução encontrou falha; o log e a Landing permitem investigar a ocorrência. |

Consulta das execuções:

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

Consulta do progresso incremental:

```sql
%sql
SELECT *
FROM t4_ingestao.bronze.control_ingestion_state;
```

Nas cargas full mais antigas das evidências, `qtd_acumulada_origem` e `perc_divergencia_acumulada` estão nulos. Esses campos foram adicionados depois e não contêm uma medição daquelas execuções. As contagens esperadas, lidas e reconciliadas continuam disponíveis. Nas quatro execuções de `comments`, os campos acumulados estão preenchidos.

## 13. Resultados

As evidências estão em [docs/evidencias/](docs/evidencias/):

- [log_controle_ingestao.csv](docs/evidencias/log_controle_ingestao.csv): dez execuções, cobrindo as seis coleções.
- [log_status_comments.csv](docs/evidencias/log_status_comments.csv): resumo das quatro execuções de `comments`.

| Coleção e cenário | Lidos | Novos gravados | Acumulado no destino |
|---|---:|---:|---:|
| `users` — inicial | 185 | 185 | 185 |
| `users` — repetição | 185 | 0 | 185 |
| `theaters` — full | 1.564 | 1.564 | 1.564 |
| `sessions` — full | 1 | 1 | 1 |
| `movies` — full | 23.539 | 23.539 | 23.539 |
| `embedded_movies` — full | 1.500 | 1.500 | 1.500 |
| `comments` — bootstrap | 50.333 | 50.333 | 50.333 |
| `comments` — sem novidades | 3 | 0 | 50.333 |
| `comments` — segunda repetição | 3 | 0 | 50.333 |
| `comments` — com novidade | 4 | 1 | 50.334 |

As dez execuções terminaram com `SUCCESS`. A soma do último acumulado de cada coleção é de **77.123 registros**. As repetições de `users` e `comments` mantiveram os acumulados, sem novas versões para documentos já existentes.

| Cenário de `comments` | `_ingestion_id` |
|---|---|
| Carga inicial | `26a7960b-8c59-4bbc-a415-1234f553e65a` |
| Sem novidades | `4db8c8f4-eb2c-408e-82b9-400ac169d0f8` |
| Com novidade | `07c0eb6c-5fc1-41ef-b787-3037fd0ae203` |

No bootstrap, a watermark final foi `2026-12-19T21:06:24.101000Z`. Nas duas repetições sem novidades, o valor permaneceu igual. Os três documentos relidos pertenciam à janela de sobreposição e já estavam no destino.

Na execução com novidade, foram lidos quatro documentos: três existentes e um novo. O acumulado passou de 50.333 para **50.334**, e a watermark avançou para `2026-12-19T21:06:24.102000Z`, uma diferença de um milissegundo.

Nos CSVs, as quantidades esperadas, lidas e reconciliadas coincidem. Novas versões somadas às existentes correspondem ao total reconciliado. Os percentuais registrados de chave nula, duplicidade de lote e divergência por execução são zero, assim como a quantidade em quarentena. Em `comments`, a origem acumulada coincide com os IDs únicos no destino.

Esses números correspondem aos logs exportados nas execuções documentadas.

## 14. Limitações

- Alterações em documentos antigos sem mudança de `date` podem ficar fora da janela incremental e exigir backfill.
- A sobreposição de cinco minutos cobre apenas parte dos atrasos. Novas chaves com datas anteriores à janela podem gerar divergência acumulada.
- Exclusões na origem não removem versões da Bronze e podem gerar divergência de contagem. Não há captura de exclusões por CDC.
- Contagens iguais não garantem igualdade entre conjuntos quando inclusões e exclusões se compensam.
- Planejamento, contagem e leitura do cursor são consultas separadas, sem um snapshot transacional compartilhado.
- As execuções de uma mesma coleção devem ser sequenciais. A recuperação da maior watermark não substitui um controle de concorrência.
- O histórico armazena versões distintas observadas, com a limitação A → B → A descrita na seção 8.
- A extração ocorre no Python do notebook. Volumes maiores podem exigir extração distribuída ou outra ferramenta.
- A Landing conserva execuções e tentativas; a retenção automatizada desses arquivos não foi implementada.
- Silver, Gold, CDC, Auto Loader e agendamento de jobs ficam fora do escopo implementado.

## 15. Requisitos e implementação

| Requisito | Atendimento na implementação |
|---|---|
| R1 — Parametrização | Configuração JSON e componente compartilhado entre as coleções. |
| R2 — Recursos | Cursor em lotes, serialização por documento, reuso de conexão, retry e controle de arquivos. |
| R3 — Cargas | Full, incremental com watermark persistida e publicação idempotente. |
| R4 — Rastreabilidade | Identificador, origem, modo, timestamp UTC e data de ingestão na Bronze. |
| R5 — Controle | Log Delta com contagens, duração, status, erro e marcadores. |
| R6 — Bronze | Delta append-only, documento completo e partição por data de ingestão. |
| R7 — Schema | Envelope explícito, documento em Extended JSON e preservação de registros inválidos. |
| R8 — Qualidade | Validação por execução, contagens acumuladas e limites de divergência configurados. |
