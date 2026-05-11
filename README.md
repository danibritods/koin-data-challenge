# Teste Prático de Engenharia de Dados

Pipeline de dados construído com **Python** e **Polars**, seguindo uma **arquitetura em camadas (medallion)** para ingestão, tratamento e modelagem analítica dos datasets `customers.csv` e `orders.csv`.

![Dashboard Analítico](docs/images/dash_business.png)

## Como Executar

**Pré-requisitos:** Python 3.11+ e [uv](https://docs.astral.sh/uv/).

```bash
# Instalar dependências
uv sync

# Executar pipeline completa
uv run python main.py

# Executar um estágio específico
uv run python main.py --stage ingest
uv run python main.py --stage transform
uv run python main.py --stage model

# Dashboard analítico
uv run streamlit run dashboard.py
```

Os arquivos gerados estarão em `data/`, organizados por camada. Os CSVs finais para consumo ficam em `data/03_gold/`.

---

## Estrutura do Projeto

```
├─ main.py                          # Ponto de entrada da pipeline
├─ dashboard.py                     # Dashboard analítico (Streamlit)
├─ pipeline/    
│  ├── config.py                    # Caminhos centralizados (configurável via env)
│  ├── types.py                     # Tipos compartilhados (ex: contrato dados limpos + anomalias)
│  ├── ingest.py                    # Bronze: CSV → Parquet + metadados de linhagem
│  ├── transform.py                 # Orquestra os assets de transformação (Silver)
│  ├── model.py                     # Orquestra os assets de modelagem (Gold)
│  └── assets/    
│    ├── __init__.py                # Utilitários compartilhados (parse_dates, validação)
│    ├── silver/    
│    │  ├── orders.py               # Limpeza e validação de pedidos
│    │  └── customers.py            # Limpeza e validação de clientes
│    └── gold/    
│       ├── fact_orders.py          # Tabela fato de pedidos
│       ├── dim_customers.py        # Dimensão de clientes
│       └── mart_orders_enriched.py # Mart analítico pedidos + clientes
├─ data/
│  ├── 00_raw/                      # Fontes externas (CSVs originais)
│  ├── 01_bronze/                   # Ingestão bruta em Parquet
│  ├── 02_silver/                   # Dados limpos e padronizados
│  ├── 03_gold/                     # Modelos analíticos (Parquet + CSV)
│  └── quarantine/                  # Registros com anomalias para revisão
├─ tests/
│  ├── schemas.py                   # Contratos de dados (Pandera) por camada
│  ├── test_ingest.py               # Ingestão: tipos, linhagem, parquet
│  ├── test_transform_orders.py     # Silver orders: parsing, validação, dedup
│  ├── test_transform_customers.py  # Silver customers: extração, LGPD, anomalias
│  └── test_gold_models.py          # Gold: year_month, segmento, métricas derivadas
├─ notebooks/    
│  └── data_exploration.ipynb       # Análise exploratória dos dados
└─ docs/                            # Notas de desenvolvimento e enunciado
```

---

## Arquitetura

O pipeline segue o padrão **medallion** com três camadas — Bronze, Silver e Gold — acrescido de uma camada transversal de **quarentena** para registros anômalos.

```
CSV (00_raw)
  │
  ▼
┌──────────┐      ┌──────────┐      ┌────────────────────────┐
│  BRONZE  │ ──▶ │  SILVER  │ ──▶ │          GOLD          │
│          │      │          │      │                        │
│ customers│      │ customers│      │  dim_customers         │
│ orders   │      │  _oper.  │      │  fact_orders           │
│          │      │  _analyt.│      │  mart_orders_enriched  │
│          │      │ orders   │      │                        │
└──────────┘      └──────────┘      └────────────────────────┘
                       │                              │
                       ▼                              ▼
                     ┌────────────────────────────────────┐
                     │          QUARANTINE                │
                     │                                    │
                     │ customers_with_anomalies           │
                     │ orders_with_anomalies              │
                     │ mart_orders_anoalies               │
                     └────────────────────────────────────┘
```



### Bronze — Ingestão

Os CSVs originais são lidos com `infer_schema_length=0` (todas as colunas como string) para preservar o dado bruto e evitar coerções silenciosas. A saída é persistida em Parquet com dois metadados de linhagem adicionados a cada registro:

| Campo | Descrição |
|---|---|
| `_source_file` | Nome canônico da fonte |
| `_ingested_at` | Timestamp UTC da ingestão |

### Silver — Tratamento

Cada asset (orders, customers) executa:

1. **Parsing e normalização** — datas multi-formato, vírgula decimal, extração de campos derivados (first_name, email_domain, phone_ddd).
2. **Deduplicação** — `unique()` remove duplicatas exatas; duplicatas remanescentes com campos inconsistentes são sinalizadas como anomalia.
3. **Validação** — cada registro recebe uma lista `anomalies` descrevendo todos os problemas encontrados. Registros com pelo menos uma anomalia são desviados para quarentena.
4. **Metadado de linhagem** — `_transformed_at` é adicionado e propagado junto com os metadados da bronze.

A camada Silver produz **duas projeções** para clientes:

- **`customers_operational`** — schema completo com PII (nome, CPF hash, e-mail, telefone). Em produção, teria acesso restrito via políticas de controle de coluna (ex: column-level security no BigQuery/Databricks).
- **`customers_analytics`** — schema pseudonimizado: apenas `first_name`, `email_domain` e `phone_ddd` — dados suficientes para análise sem exposição de informações sensíveis.

### Gold — Modelagem

Os metadados de linhagem são **descartados** nesta camada para manter o schema de consumo limpo.

| Tabela | Tipo | Descrição |
|---|---|---|
| `fact_orders` | Fato | Pedidos com `year_month` pré-calculado para facilitar consultas de BI |
| `dim_customers` | Dimensão | Clientes com `inferred_customer_segment` (corporate, personal, unknown) derivado do domínio de e-mail |
| `mart_orders_enriched` | Mart | Join fato + dimensão com métricas analíticas derivadas: `is_first_order`, `days_since_registration_at_order`, `is_revenue_recognized` |
| `buyer_metrics` | Métricas | Agregação em granularidade de comprador, incluindo consolidação de comportamento de compra e retenção |

#### Regras de Negócio Analíticas

Para garantir consistência nas métricas, algumas definições canônicas foram estabelecidas na camada Gold:

- **Comprador**: Diferente de um cliente genérico, um comprador é definido como um cliente que possui **pelo menos um pedido validado** no mart de negócio. A tabela `buyer_metrics` contém exclusivamente compradores.
- **Comprador Recente (`is_recent_buyer`)**: Um comprador cujo último pedido ocorreu nos **últimos 30 dias**. Como o dataset provido é estático, a janela de 30 dias é ancorada retrospectivamente a partir da maior data de pedido (`max(order_date)`) presente em toda a base, garantindo que o cálculo reflita o estado mais recente dos dados simulados.

### Quarentena

Registros com anomalias são desviados para arquivos separados com a lista completa de problemas detectados, preservando todos os campos originais para revisão humana. As anomalias detectadas incluem:

**Orders:** `missing_order_id`, `missing_customer_id`, `missing_amount`, `inconsistent_duplicate`, `invalid_date`, `negative_amount`, `invalid_status`, `invalid_payment_method`

**Customers:** `missing_customer_id`, `inconsistent_duplicate`, `missing_cpf_hash`, `duplicate_cpf_hash`, `missing_name`, `invalid_date`, `invalid_status`

**Mart Orders Enriched:** `order_before_customer_created` (pedidos realizados antes da data de criação do cliente)

![Tabela de quarentena](docs/images/dash_quarantine_table.png)

---

## Decisões Técnicas

### Por que Polars?

Polars foi escolhido por oferecer uma API expressiva baseada em expressões que permite compor transformações de forma declarativa e legível. Além disso, é memory-efficient e significativamente mais rápido que pandas para volumes maiores de dados, o que favorece a escalabilidade da solução sem mudança de ferramenta.

### Por que Parquet como formato intermediário?

Parquet preserva tipos de dados (datas, decimais) entre estágios sem risco de perda de informação por serialização CSV. Também é compacto e otimizado para leitura colunar, facilitando consultas analíticas. Os CSVs são gerados apenas na camada Gold, como entrega final conforme solicitado no enunciado.

### Validação estrita de categóricos

Para as colunas `status` e `payment_method`, optei por **validar** os valores esperados ao invés de silenciosamente padronizá-los (por exemplo, corrigindo capitalização). A razão é que, se o upstream alterar a forma como esses valores são emitidos, um pipeline que corrige silenciosamente mascararia um possível schema drift. Com a validação, qualquer valor inesperado é flagrado como anomalia, tornando a pipeline um mecanismo de detecção de mudanças na fonte.

### Tratamento de duplicatas em orders

Duplicatas exatas são eliminadas com `unique()`. O caso do pedido `O00076`, que aparece com dois valores de `amount` distintos (550.98 e 999.99), é uma inconsistência que requer investigação. Ambos os registros são desviados para quarentena com a anomalia `inconsistent_duplicate`. Caso os registros apresentassem timestamps diferentes, poderíamos ter uma regra de negócio para priorizar um em detrimento do outro, mas ainda assim seria importante investigar a causa da duplicidade inconsistente e corrigir upstream ou estabelecer uma regra de negócio para processar esses casos.

### Tratamento de duplicatas em customers

Os quatro clientes duplicados (`C0005`, `C0015`, `C0030`, `C0045`) apresentam inconsistências em campos diferentes (e-mail, telefone, status, endereço). Cada caso exigiria uma regra de resolução ad-hoc e potencialmente incorreta. Por exemplo, inferir o telefone correto pelo DDD da cidade é frágil e impreciso. A decisão foi enviar todos para quarentena com a expectativa de resolução manual ou regra de negócio explícita, evitando falsos positivos no dataset limpo.

### Valores negativos em amount

Dois pedidos apresentam `amount` negativo (`O00058`: -476.93, `O00121`: -608.82). Embora pudessem teoricamente representar um estorno, não existe um pedido anterior de mesmo valor e mesmo cliente. Além disso, ambos os pedidos apresentam status distintos, portanto, o cenário mais provável é tratar-se de erro de entrada. Ambos são enviados para quarentena.

### Campos opcionais em customers

`email` e `phone` foram tratados como campos opcionais: registros com valores nulos nesses campos não são quarentenados. Essa decisão assumiu que a regra de negócio não exige esses dados para cadastro. Em produção, essa regra seria validada com o time de produto.

### Pedidos com viagem no tempo

Alguns clientes realizaram seus primeiros pedidos antes da sua data de criação no sistema. Por exemplo, o cliente C00044 realizou seu primeiro pedido em 2023-05-02, mas sua data de criação é 2023-06-01. Qualquer pedido com `order_date < created_at` é sinalizado com a anomalia `order_before_customer_created` e desviado para a quarentena, garantindo que o modelo analítico e as métricas de tempo de vida do cliente (LTV/tenure) tenham uma linha do tempo estritamente coerente.

### LGPD e privacidade

Os dados contêm PII (nome completo, CPF hash, e-mail, telefone). A estratégia adotada segue o princípio da **minimização de dados**:

- A projeção **analytics** pseudonimiza os dados extraindo apenas `first_name`, `email_domain` e `phone_ddd` — suficientes para segmentação e análise, sem expor dados identificáveis.
- A projeção **operational** mantém os dados completos, destinada a contextos que exigem acesso pleno (suporte ao cliente, obrigações legais).
- Na camada Gold, `dim_customers` consome a projeção analytics, garantindo que o schema de consumo analítico não contenha PII.

Em produção, essa separação seria substituída por controle de acesso em nível de coluna na mesma tabela física, evitando duplicação de dados.

### Escalabilidade e reprocessamento

Embora o volume atual seja pequeno, a arquitetura foi projetada para escalar:

- **Metadados de linhagem** (`_source_file`, `_ingested_at`, `_transformed_at`) permitem rastrear a origem de cada registro e viabilizar reprocessamento seletivo.
- **Parquet** como formato intermediário suporta particionamento por data e leitura colunar eficiente.
- **Modularidade** — cada asset é uma função pura que recebe um DataFrame e retorna um resultado tipado (`TransformResult`), facilitando a adição de novas fontes e transformações.
- **Estágios independentes** — o pipeline pode ser executado por estágio (`--stage ingest|transform|model`), facilitando reprocessamento parcial.
- **Configuração externalizada** — `PIPELINE_DATA_DIR` permite redirecionar a saída via variável de ambiente, facilitando testes e deploys distintos.
- A estrutura é amigável para integração com um **orquestrador** (Dagster, Airflow) — cada `materialize()` é um nó natural do DAG.

---

## Testes

```bash
uv run pytest
```

53 testes unitários cobrindo as três camadas do pipeline, com contratos de dados definidos via **Pandera**:

| Arquivo | Camada | O que valida |
|---|---|---|
| `test_ingest.py` | Bronze | Colunas lidas como string, metadados de linhagem adicionados, saída em Parquet, preservação dos dados originais |
| `test_transform_orders.py` | Silver | Parsing de datas (3 formatos), vírgula decimal, valores nulos/negativos, deduplicação exata vs. inconsistente, validação de categóricos, acúmulo de anomalias múltiplas |
| `test_transform_customers.py` | Silver | Extração de first_name/email_domain/phone_ddd, deduplicação, anomalias (created_at nulo, cpf_hash nulo, status inválido), separação de projeções LGPD (analytics sem PII) |
| `test_gold_models.py` | Gold | year_month, segmentação por domínio de e-mail (corporate/personal/unknown), is_first_order, days_since_registration, is_revenue_recognized, descarte de linhagem |
| `schemas.py` | Todas | Contratos Pandera com tipos exatos (pl.Date, pl.Decimal(18,2)), nullability, valores permitidos (isin) e regex (year_month). Schemas Gold são `strict=True` |

---

## Exploração dos Dados

A análise exploratória que orientou as decisões de tratamento está documentada no notebook [`notebooks/data_exploration.ipynb`](notebooks/data_exploration.ipynb). Nele, cada coluna de ambos os datasets foi inspecionada para identificar padrões, inconsistências e anomalias antes da implementação da pipeline.
