# ADR-001: Gold Layer — Star Schema / Galaxy Schema Design

## Status

Accepted

## Contexto

A Gold Layer é a camada de consumo analítico do Lakehouse. Ela precisa:

1. Responder perguntas de negócio em latência adequada para Power BI DirectQuery
2. Manter precisão histórica (ex.: receita com preços que estavam vigentes no momento da venda)
3. Ser simples o suficiente para analistas de negócio entenderem sem documentação extensa
4. Ser extensível para novos domínios sem reescrever o modelo existente

As fontes de dados disponíveis na Silver Layer são: `orders` (carrinhos DummyJSON), `products` (FakeStore API), `customers` (DummyJSON), `payments` (derivado de carrinhos).

---

## Decisão

### Esquema escolhido: Galaxy Schema (Kimball Bus Architecture)

O modelo possui dois fatos em granularidades diferentes, compartilhando as mesmas dimensões:

```
                         ┌─────────────┐
                         │  dim_date   │
                         │─────────────│
                         │ date_sk  PK │
                         └──────┬──────┘
                                │FK (order_date_sk)
          ┌─────────────────────┼──────────────────────────┐
          │                     │                          │
   ┌──────┴───────┐    ┌────────┴──────────┐    ┌─────────┴─────────┐
   │ dim_customer │    │   fact_orders     │    │ fact_order_items  │
   │──────────────│    │───────────────────│    │───────────────────│
   │ customer_sk  ├───→│ order_sk       PK │    │ order_item_sk  PK │
   │ customer_id  │    │ order_id       NK │←───│ order_sk       FK │
   │ first_name   │    │ customer_sk    FK │    │ order_id          │
   │ ...          │    │ order_date_sk  FK │    │ product_sk     FK │
   │ _is_current  │    │ subtotal          │    │ category_sk    FK │
   │ _valid_from  │    │ discount_amount   │    │ quantity          │
   │ _valid_to    │    │ total_amount      │    │ unit_price        │
   └──────────────┘    │ total_products    │    │ line_total        │
                       │ total_quantity    │    └─────────┬─────────┘
                       └───────────────────┘             │FK product_sk
                                                         ▼
                                                ┌────────────────┐
                                                │  dim_product   │
                                                │────────────────│
                                                │ product_sk  PK │
                                                │ product_id  NK │
                                                │ category_sk FK ├──→ ┌──────────────┐
                                                │ title          │    │ dim_category │
                                                │ price          │    │──────────────│
                                                │ _is_current    │    │ category_sk  │
                                                │ _valid_from    │    │ category_name│
                                                │ _valid_to      │    │ category_slug│
                                                └────────────────┘    └──────────────┘
```

---

## Decisões de Modelagem

### 1. Dois fatos: `fact_orders` e `fact_order_items`

**Problema:** `fact_orders` tem granularidade de pedido; um pedido tem N produtos de M categorias. Adicionar `product_sk` e `category_sk` ao `fact_orders` exigiria fan-out (N linhas por pedido), quebrando os agregados de receita total (soma dupla de `total_amount`).

**Decisão:** Dois fatos separados, cada um com sua granularidade bem definida:
- `fact_orders` → grain = um pedido; métricas de pedido (receita total, desconto total, quantidade total)
- `fact_order_items` → grain = uma linha de pedido; métricas de produto (quantidade, preço unitário, receita por linha)

**Consequências:**
+ Sem risco de fan-out / soma dupla
+ Cada fato responde uma classe de perguntas sem ambiguidade
+ Power BI define dois conjuntos de relacionamentos independentes (bus architecture)
- Análises que cruzam os dois fatos exigem duas queries ou uma bridge table

---

### 2. SCD Type 2 para `dim_customer` e `dim_product`

**Problema:** Clientes mudam de endereço; produtos mudam de preço e categoria. Se um pedido histórico for analisado com os dados atuais do cliente/produto, os valores de receita e segmentação estarão errados.

**Decisão:** SCD Type 2 — quando um atributo rastreado muda, a linha existente é expirada (`_is_current = False`, `_valid_to = data de hoje`) e uma nova versão é inserida (`_is_current = True`, `_valid_from = data de hoje`, `_valid_to = 9999-12-31`).

**Chave surrogate versionada:**
```
product_sk = ABS(XXHASH64(product_id, FORMAT(valid_from, "yyyyMMdd")))
```

A data de vigência faz parte do hash → cada versão tem um SK diferente → o `fact_order_items` sempre aponta para o produto que estava vigente na data do pedido.

**Consequências:**
+ Histórico preservado com precisão
+ Relatórios de margem calculados com preços históricos corretos
- Joins em dimensões SCD2 exigem `AND _is_current = TRUE` para pegar apenas a versão atual
- Aumenta o volume de linhas nas dimensões ao longo do tempo

---

### 3. SCD Type 1 para `dim_category`

**Problema:** Categorias são hierarquias de classificação, não entidades com estado histórico relevante. Se "men's clothing" for renomeado para "menswear", todos os produtos devem mostrar o novo nome — inclusive em pedidos históricos.

**Decisão:** SCD Type 1 (overwrite). A linha é atualizada in-place via `MERGE ON category_sk`.

**Consequências:**
+ Simplicidade — sem `_is_current`, sem `_valid_from/_to`
+ Relatórios sempre mostram o nome de categoria correto (atual)
- Impossível auditar nomes históricos de categorias (aceito: esse requisito não existe)

---

### 4. Estratégia de Surrogate Keys: `ABS(XXHASH64(...))`

**Problema:** `monotonically_increasing_id()` do Spark não é determinístico entre execuções — re-runs geram SKs diferentes para o mesmo registro, corrompendo o MERGE e duplicando linhas.

**Decisão:** SK determinístico via `F.abs(F.xxhash64(natural_key_cols...))`:
- Mesma entrada → mesmo SK, sempre
- Re-runs são 100% idempotentes (MERGE atualiza sem inserir duplicata)
- Sem dependência de sequência ou max(SK)+1 (que falha em updates paralelos)

**`ABS()` necessário:** `xxhash64` retorna `LONG`, que pode ser negativo. Alguns sistemas de BI tratam PKs negativos como inválidos.

**Exceção — `dim_date`:**
- `date_sk = YYYYMMDD` (ex.: 20240115) já é determinístico, humano-legível e autoexplicativo
- Não precisamos de hash; o próprio formato funciona como SK + NK

---

### 5. `date_sk` como inteiro YYYYMMDD

**Problema:** Chaves de data geralmente são implementadas como sequência aleatória ou como a própria `DATE`. Sequência aleatória é opaca; usar `DATE` como FK cria joins implicitamente lentos em alguns sistemas.

**Decisão:** `date_sk = CAST(DATE_FORMAT(date, "yyyyMMdd") AS INT)`

Vantagens:
- Human-readable em query results e no debugger
- Range filter sem CAST: `WHERE date_sk BETWEEN 20240101 AND 20241231`
- Ordena naturalmente (cronológico = numérico crescente)
- Elimina a necessidade de uma coluna NK separada

---

### 6. `dim_category` derivada de `silver.products`

**Problema:** A FakeStore API embute a categoria como string dentro do produto (não há endpoint separado de categorias). A Escuelajs API tem uma entidade Category própria, mas os IDs não se mapeiam diretamente aos produtos FakeStore.

**Decisão:** `dim_category` é gerada com `DISTINCT category FROM silver.products`. As categorias Escuelajs são uma **melhoria futura documentada** — requer uma chave de integração entre as duas fontes, fora do escopo do MVP.

**Consequências:**
+ Implementação simples sem dependência externa
+ Categorias são sempre consistentes com os produtos existentes
- `dim_category` não inclui metadados ricos da Escuelajs (imagem, slug canônico)
- Categorias sem produtos não aparecem na dimensão

---

### 7. Unknown Member (SK = -1)

**Problema:** Se um cliente é excluído da Silver mas seus pedidos existem na Bronze, o join `fact_orders → dim_customer` falha. `LEFT JOIN` produz `NULL` em `customer_sk`. Queries com `GROUP BY customer_sk` criam um bucket `NULL` que se comporta de forma inconsistente entre SQL engines e ferramentas de BI.

**Decisão:** `COALESCE(customer_sk, -1L)` — SKs não resolvidos recebem `-1`. Uma linha com `customer_sk = -1` pode (opcionalmente) ser inserida em `dim_customer` com `full_name = 'Unknown'` para que o JOIN sempre produza resultado.

**Consequências:**
+ Nenhum fato é descartado por falha de lookup
+ GROUP BY sempre produz resultado completo; o bucket -1 é auditável
- Requer filtro `WHERE customer_sk != -1` em relatórios que excluem pedidos não rastreáveis

---

### 8. Estratégia de Particionamento

| Tabela              | Partição          | Justificativa |
|---------------------|-------------------|---------------|
| `fact_orders`       | `(year, month)`   | Queries de receita são sempre time-range; particionar por mês evita scan full |
| `fact_order_items`  | `(year, month)`   | Mesma lógica; join com fact_orders via `order_sk` já filtra a partição |
| `dim_date`          | `(year)`          | 10 anos = 10 partições; pequenas o suficiente para cache completo |
| `dim_customer`      | sem partição      | Volume pequeno; SCD2 dificulta particionamento por data de vigência |
| `dim_product`       | sem partição      | Idem |
| `dim_category`      | sem partição      | Máximo ~20 categorias; qualquer partição seria overhead |

---

### 9. Star vs Snowflake: `dim_product → dim_category`

**Trade-off:** O modelo tem um elemento de Snowflake — `dim_product` referencia `dim_category` via FK. Uma Star pura desnormalizaria `category_name` diretamente em `dim_product`.

**Decisão:** Manter a normalização porque:
1. `dim_category` é uma entidade com identidade própria (SK, slug, nome) e pode crescer com atributos Escuelajs
2. `category_name` em `dim_product` ficaria redundante em todas as versões SCD2 do produto
3. Power BI resolve Snowflake trivialmente via relacionamentos de tabela

**Mitigação do custo de join:** `category_sk` é denormalizado em `fact_order_items` — queries de categoria no fato de linha não precisam passar por `dim_product`.

---

## Consequências Globais

**Positivas:**
+ Modelo compatível com Power BI DirectQuery (Star/Galaxy são os formatos nativos)
+ Histórico preservado para análises de cohort e margens históricas
+ Idempotência total — pipeline pode reprocessar sem corrupção
+ Todos os FKs resolvíveis via MERGE determinístico

**Negativas:**
- SCD2 exige sempre filtrar `_is_current = TRUE` em relatórios que não precisam de histórico
- Galaxy Schema (dois fatos) exige que analistas entendam qual fato usar para cada pergunta
- `dim_category` sem enriquecimento Escuelajs limita atributos disponíveis por categoria

---

## Melhorias Futuras

1. **Escuelajs integration** — enriquecer `dim_category` com imagem e slug canônico da API Escuelajs via chave de integração (category_name match)
2. **dim_date — feriados** — adicionar coluna `is_holiday` via tabela de referência externa
3. **fact_payments** — fato de pagamentos para análise de métodos de pagamento e taxa de falha
4. **SCD Type 2 para `dim_category`** — se categorias passarem a ter histórico relevante para o negócio
