# Rascunho do Dashboard

Objetivo: organizar possíveis métricas e visualizações para um dashboard Streamlit business-first, com abas separadas para qualidade dos dados e privacidade/linhagem.

## Vocabulário canônico

- Evitar "usuário" no dashboard.
- **Cliente**: pessoa cadastrada na base de clientes, independentemente de ter realizado pedido.
- **Comprador**: cliente com pelo menos um pedido validado no mart de negócio.
- **Cliente Cadastralmente Ativo**: cliente com `customer_status == "active"`.
- **Comprador Recente**: comprador cujo último pedido ocorreu nos 30 dias anteriores à maior `order_date` da base, inclusive.
  - Regra técnica: `last_order_date >= max(order_date) - 30 dias`.
  - Como a base é estática, a janela deve ser ancorada na maior `order_date` do dataset, não na data corrente.

## TODOs de modelagem antes do dashboard

- [x] Criar Gold asset `buyer_metrics` em granularidade de comprador, incluindo somente clientes com pelo menos um pedido validado.
- [x] Incluir em `buyer_metrics`: `customer_id`, `customer_first_name`, `customer_city`, `customer_state`, `customer_status`, `customer_created_at`, `inferred_customer_segment`, `total_orders`, `first_order_date`, `last_order_date`, `gross_order_value`, `recognized_revenue`, `average_order_value`, `days_since_registration_to_first_order`, `order_span_days`, `is_recent_buyer`.
- [x] Nome técnico do indicador de **Comprador Recente** decidido: `is_recent_buyer`.

## Aba 1 — Negócio

Fontes preferenciais:

- `data/03_gold/mart_orders_enriched.parquet` para análises em granularidade de pedido.
- `data/03_gold/buyer_metrics.parquet` para análises em granularidade de comprador.

### KPIs principais

- **Receita Reconhecida**: soma de `amount` para pedidos com `status == "paid"`.
- **Valor Bruto de Pedidos**: soma de `amount` para todos os pedidos validados.
- Total de pedidos.
- Total de compradores.
- Ticket médio.
- Percentual de primeiros pedidos.
- Total de **Compradores Recentes**.

### Família 1 — Resultado financeiro

- Receita Reconhecida por mês.
- Valor Bruto de Pedidos por mês.
- Ticket Médio de Pedidos por mês.
- Receita Reconhecida por método de pagamento.

### Família 2 — Funil / ciclo de pedidos

- Distribuição de status de pedido.
- Cancelamentos por mês.
- Reembolsos por mês, se houver status `refunded`.

### Família 3 — Comportamento de compradores

- Distribuição do número de pedidos por comprador.
- Percentual de compradores com 1, 2 e 3+ pedidos.
- Compradores Recentes: quantidade e participação.
- Distribuição de dias entre cadastro e primeira compra.
- Tempo de Relacionamento de Compra: `order_span_days`, dias entre primeira e última compra.

### Família 4 — Segmentação

- Compradores por segmento.
- Receita Reconhecida por segmento.
- Ticket Médio de Pedidos por segmento.

### Família 5 — Geografia

- Pedidos por estado brasileiro dos clientes.
- Valor Bruto de Pedidos por estado.
- Ranking de cidades por pedidos ou valor.

### Família 6 — Aquisição / base

- Novos clientes por mês, baseado em `customer_created_at`.
- Primeiras compras por mês, baseado em `first_order_date`.

### Rankings candidatos

- Ranking de compradores com mais pedidos.
- Ranking de compradores por Valor Bruto de Pedidos.
- Ranking de compradores por Receita Reconhecida.
- Observação: rankings por pessoa podem ser pouco informativos em base pequena e devem evitar exposição desnecessária de identificação.

## Aba 2 — Qualidade dos Dados

Objetivo: mostrar por que os dados Gold são confiáveis e quais registros foram excluídos para revisão.

### KPIs de qualidade

- Total de registros em quarentena.
- Total de pedidos em quarentena.
- Total de clientes em quarentena.
- Taxa de registros validados vs. quarentenados.

### Anomalias

- Contagem por tipo de anomalia.
- Contagem de anomalias por dataset: orders vs customers.
- Tabela de registros em quarentena com filtro por anomalia.

### Casos importantes para explicar

- Duplicatas inconsistentes em pedidos.
- Duplicatas inconsistentes em clientes.
- Valores negativos em `amount`.
- Datas inválidas ou ausentes.
- Campos obrigatórios ausentes.

## Aba 3 — Privacidade & Linhagem

Objetivo: evidenciar decisões de LGPD, minimização de dados e arquitetura medalhão.

### Privacidade / LGPD

- Explicar separação entre projeção operacional e projeção analítica de clientes.
- Mostrar quais campos foram removidos ou reduzidos na projeção analítica.
- Destacar que a camada Gold usa dados pseudonimizados e não expõe CPF hash, nome completo, telefone completo ou e-mail completo.

### Linhagem e camadas

- Diagrama simples: Raw CSV → Bronze → Silver → Gold → Dashboard.
- Mostrar arquivos/tabelas gerados em cada camada.
- Explicar que metadados de linhagem são mantidos em Bronze/Silver e removidos da Gold para consumo limpo.

## Fora de escopo por enquanto

- Abas separadas para Pedidos e Clientes, porque o dataset é pequeno.
- Métricas em tempo real, porque a base é estática.
- Drill-down operacional com PII, porque o dashboard deve ser analítico e privacy-aware.
