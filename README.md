# atmos-adf

Pipelines de ingestão do projeto **Atmos**, construídos no **Azure Data Factory**. Eles coletam dados meteorológicos de duas fontes, a API **Visual Crossing** e a base pública do **INMET** no **Google BigQuery**, e gravam tudo na camada *landing* de um **Azure Data Lake Storage Gen2**. As credenciais ficam no **Azure Key Vault**. Este repositório guarda a versão de todos os artefatos do ADF, por meio da integração nativa com Git.

> Este repositório cobre a etapa de **ingestão** de um projeto de dados completo na Azure. As próximas etapas processam esses dados no Azure Databricks com a arquitetura medalhão (bronze, silver e gold).

---

## Arquitetura

![Arquitetura do projeto](docs/arquitetura.png)

Fluxo da etapa de ingestão:

```mermaid
flowchart LR
    subgraph Fontes
        VC[Visual Crossing API<br/>HTTP / JSON]
        BQ[Google BigQuery<br/>basedosdados.br_inmet_bdmep]
    end

    subgraph Azure["Azure · rg-fatmos-dev-westus2-001"]
        ADF[Azure Data Factory<br/>adf-fatmos-dev]
        KV[Azure Key Vault<br/>kv-atmos-devwestus2-001]
        ADLS[(ADLS Gen2<br/>safatmosdevwestus2001<br/>container: atmos-landing-dev-001)]
    end

    GH[GitHub<br/>atmos-adf]
    DBX[Azure Databricks<br/>arquitetura medalhão]

    VC --> ADF
    BQ --> ADF
    KV -. segredos .-> ADF
    ADF --> ADLS
    GH -. versionamento .-> ADF
    ADLS -. próximas etapas .-> DBX
```

| Componente | Recurso | Função |
|---|---|---|
| Resource Group | `rg-fatmos-dev-westus2-001` | Agrupa todos os recursos do projeto |
| Storage Account (ADLS Gen2) | `safatmosdevwestus2001` | Data Lake. O container `atmos-landing-dev-001` recebe os dados brutos |
| Key Vault | `kv-atmos-devwestus2-001` | Guarda a chave da API Visual Crossing e a credencial da conta de serviço do GCP |
| Data Factory | `adf-fatmos-dev` | Orquestra a ingestão |
| GitHub | `atmos-adf` | Guarda a versão dos artefatos do ADF (branches `main` e `adf-publish`) |

---

## Fontes de dados

### Visual Crossing (API REST)
API de clima com dados históricos e previsões. A chamada usa o endpoint *timeline*:

```
https://weather.visualcrossing.com/VisualCrossingWebServices/rest/services/timeline/{city}/{date}?unitGroup=metric&include=days&key={api_key}
```

### INMET via BigQuery (Base dos Dados)
Microdados das estações meteorológicas do INMET (BDMEP), publicados pela [Base dos Dados](https://basedosdados.org/) na tabela pública `basedosdados.br_inmet_bdmep.microdados`.

---

## Estrutura do repositório

```
atmos-adf/
├── linkedService/
│   ├── ls_adlsg2_atmos_dev.json          # Conexão com o Data Lake (ADLS Gen2)
│   ├── ls_akv_atmos_dev.json             # Conexão com o Key Vault
│   ├── ls_bigquery_inmet_dev.json        # Conexão com o BigQuery (chave da conta de serviço no Key Vault)
│   └── ls_http_visualcrossing_dev.json   # Conexão HTTP com a API Visual Crossing
├── dataset/
│   ├── ds_json_visualcrossing_src_dev.json      # Origem: resposta JSON da API
│   ├── ds_json_visualcrossing_landing_dev.json  # Destino: JSON particionado no ADLS
│   ├── ds_biquery_inmet_src_dev.json            # Origem: tabela do INMET no BigQuery
│   └── ds_csv_inmet_landing_dev.json            # Destino: CSV particionado no ADLS
├── pipeline/
│   ├── pl_ingest_visualcrossing_landing_dev_daily.json    # Carga diária
│   ├── pl_ingest_visualcrossing_landing_dev_history.json  # Carga histórica (intervalo de datas)
│   └── pl_ingest_inmet_landing_dev.json                   # Carga do INMET por estação e ano
└── trigger/
    └── tr_daily_visualcrossing_dev.json  # Agendamento diário da carga Visual Crossing
```

---

## Pipelines

### `pl_ingest_visualcrossing_landing_dev_daily`
Busca os dados do dia atual de uma cidade.

| Parâmetro | Tipo | Exemplo |
|---|---|---|
| `city` | string | `riodejaneiro` |

**Fluxo:** `web_get_apikey` (lê a chave no Key Vault com Managed Identity) → `current_date` (`@utcNow('yyyy-MM-dd')`) → `copy_visualcrossing_to_landing`

### `pl_ingest_visualcrossing_landing_dev_history`
Faz a carga histórica de um intervalo de datas e chama a API uma vez por dia do intervalo.

| Parâmetro | Tipo | Exemplo |
|---|---|---|
| `city` | string | `riodejaneiro` |
| `startDate` | string | `2025-01-01` |
| `endDate` | string | `2025-12-31` |

**Fluxo:** `web_get_apikey` → `set_date_list` → `foreach_date` (10 cópias em paralelo) → `copy_visualcrossing_to_landing`

A lista de dias vem da diferença em *ticks* entre as duas datas (1 dia = 864.000.000.000 ticks):

```
@range(0, add(div(sub(ticks(pipeline().parameters.endDate), ticks(pipeline().parameters.startDate)), 864000000000), 1))
```

### `pl_ingest_inmet_landing_dev`
Extrai do BigQuery os microdados de uma estação do INMET, ano a ano.

| Parâmetro | Tipo | Exemplo |
|---|---|---|
| `id_estacao` | string | `A001` |
| `startYear` | int | `2018` |
| `endYear` | int | `2024` |

**Fluxo:** `set_year_list` → `foreach_ano` (5 cópias em paralelo) → `copy_inmet_to_landing`

Consulta dinâmica executada para cada ano:

```sql
select * from `basedosdados.br_inmet_bdmep.microdados`
WHERE id_estacao = '<id_estacao>' AND ano = <ano>
```

---

## Organização da camada landing

Os dados são particionados no estilo Hive. Todos os caminhos e nomes de arquivo ficam em minúsculas (`toLower`).

```
atmos-landing-dev-001/
└── landing/
    ├── visualcrossing/
    │   └── {city}/year=YYYY/month=MM/day=DD/
    │       └── atmos_{city}_{yyyyMMddHHmmss}.json
    └── inmet/
        └── microdados/{id_estacao}/ano=YYYY/
            └── atmos_{id_estacao}_{ano}_{yyyyMMddHHmmss}.csv
```

> O INMET é gravado em CSV para facilitar a inspeção visual nesta fase. Em produção, o formato recomendado é **Parquet**.

---

## Agendamento

| Trigger | Pipeline | Frequência |
|---|---|---|
| `tr_daily_visualcrossing_dev` | `pl_ingest_visualcrossing_landing_dev_daily` | Diária, às 07:00 (horário de Brasília) |

---

## Segurança

- **Nenhuma credencial fica no código.** A chave da Visual Crossing (`visualcrossing-api-key-dev`) e o JSON da conta de serviço do GCP (`adf-bigquery-reader`) ficam no Azure Key Vault.
- O ADF se autentica no Key Vault e no ADLS com **Managed Identity**:
  - Storage Account: papel **Storage Blob Data Contributor**
  - Key Vault: Access Policy com permissões **Get** e **List** em segredos
- A conta de serviço do GCP tem só os papéis necessários: **BigQuery Data Viewer**, **BigQuery Job User** e **BigQuery Read Session User**.

---

## Convenções de nomenclatura

Os nomes seguem o padrão do [Cloud Adoption Framework da Microsoft](https://learn.microsoft.com/azure/cloud-adoption-framework/ready/azure-best-practices/resource-naming).

| Artefato | Padrão | Exemplo |
|---|---|---|
| Recursos Azure | `prefixo-workload-ambiente-região-instância` | `rg-fatmos-dev-westus2-001` |
| Linked Service | `ls_conector_fonte_ambiente` | `ls_http_visualcrossing_dev` |
| Dataset | `ds_formato_fonte_papel_ambiente` | `ds_json_visualcrossing_src_dev` |
| Pipeline | `pl_ação_fonte_destino_ambiente[_modo]` | `pl_ingest_visualcrossing_landing_dev_daily` |
| Trigger | `tr_frequência_fonte_ambiente` | `tr_daily_visualcrossing_dev` |

---

## Como reproduzir

1. Crie o Resource Group, a Storage Account com **hierarchical namespace** ativado (ADLS Gen2), o container `atmos-landing-dev-001`, o Key Vault e o Data Factory.
2. Conecte o Data Factory a este repositório em *Manage → Git configuration* (branch de colaboração `main`, branch de publicação `adf-publish`).
3. Dê à Managed Identity do ADF as permissões descritas em [Segurança](#segurança).
4. Crie os segredos no Key Vault:
   - `visualcrossing-api-key-dev`: chave da sua conta na [Visual Crossing](https://www.visualcrossing.com/account/)
   - `adf-bigquery-reader`: conteúdo do JSON da conta de serviço do GCP
5. Ajuste nos linked services e nas Web Activities as URLs que dependem do seu ambiente (nome da storage account, do Key Vault e o `projectId` do GCP).
6. Publique e execute os pipelines com *Trigger now*, passando os parâmetros.

---

## Tecnologias

![Azure Data Factory](https://img.shields.io/badge/Azure%20Data%20Factory-0078D4?logo=microsoftazure&logoColor=white)
![ADLS Gen2](https://img.shields.io/badge/ADLS%20Gen2-0078D4?logo=microsoftazure&logoColor=white)
![Azure Key Vault](https://img.shields.io/badge/Azure%20Key%20Vault-0078D4?logo=microsoftazure&logoColor=white)
![Google BigQuery](https://img.shields.io/badge/BigQuery-669DF6?logo=googlebigquery&logoColor=white)
![GitHub](https://img.shields.io/badge/GitHub-181717?logo=github&logoColor=white)
