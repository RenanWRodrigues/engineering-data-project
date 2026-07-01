# ADR-003: Python Architecture — SOLID, ABC Contracts, and Dependency Injection

## Status

Accepted

## Contexto

Um projeto de Engenharia de Dados com múltiplos domínios (orders, products, customers, payments), múltiplas camadas (Bronze, Silver, Gold) e múltiplas fontes de dados precisa de uma arquitetura Python que:

1. **Permita adicionar novos domínios** sem modificar código existente
2. **Seja testável em isolamento** — transformadores sem Spark, jobs sem Delta, DQ sem dados reais
3. **Reduza acoplamento** entre ingestão, transformação, qualidade e persistência
4. **Seja consistente** — o mesmo padrão em todas as camadas

## Decisão

### 1. Abstract Base Classes como contratos de camada

Cada camada tem seu próprio ABC que define o contrato obrigatório:

| Classe | Responsabilidade | Properties obrigatórias |
|---|---|---|
| `BronzeTransformer` | Raw → Bronze: cast, rename, flatten | `domain`, `source`, `merge_key`, `partition_columns`, `hash_columns`, `raw_schema` |
| `SilverTransformer` | Bronze → Silver: clean, dedup, DQ | `domain`, `natural_key`, `merge_key`, `partition_columns`, `dq_rules` |
| `GoldTransformer` | Silver → Gold: Star Schema | `output_table`, `merge_key`, `partition_columns` |
| `Scd2GoldTransformer(GoldTransformer)` | Dimensões SCD2 | + `natural_key`, `scd2_change_columns` |
| `AggGoldTransformer(GoldTransformer)` | Agregações (overwrite_partition) | marker — sem novos abstracts |
| `BaseConnector` | API HTTP | `base_url`, `connect()`, `close()` |

**Por que ABCs em vez de Protocols?**

Protocols seriam mais flexíveis (duck typing sem herança). ABCs foram escolhidos porque:
- `@abstractmethod` garante em tempo de instanciação que implementações não esqueçam métodos
- IDEs dão autocomplete e error highlighting imediato
- O erro é detectado antes de qualquer teste rodar (instantiation, não runtime)
- Para este projeto, herança de `BronzeTransformer` é uma afirmação explícita de intenção — vale a verbosidade

**Protocols são usados apenas na camada de ingestão** (`Extractable`, `Transformable`, `Loadable`) onde duck typing é desejável para composição mais flexível.

### 2. Dependency Injection via `__init__` — sem singletons

Todos os jobs recebem dependências via construtor:

```python
# CERTO — testável, substituível
class SilverJob:
    def __init__(
        self,
        spark: SparkSession,
        repository: DeltaRepository,
        bronze_layer_path: str,
        silver_layer_path: str,
        dq_critical_fail_threshold: float = 0.5,
    ) -> None: ...

# ERRADO — acoplamento duro
class SilverJob:
    def __init__(self) -> None:
        self.spark = SparkSession.builder.getOrCreate()  # não testável
        self.repository = DeltaRepository(self.spark)    # não substituível
```

`Settings` (via `pydantic-settings`) é instanciado no entry point, não no módulo level. Isso garante que testes podem setar variáveis de ambiente antes de instanciar Settings sem efeitos colaterais de import.

### 3. Single Responsibility por classe

| Classe | Faz | Não faz |
|---|---|---|
| `OrderExtractor` | Extrai da API | Não transforma, não salva |
| `BronzeOrdersTransformer` | Transforma DataFrame | Não lê API, não escreve Delta |
| `DeltaRepository` | Opera Delta Lake I/O | Não conhece regras de negócio |
| `DQChecker` | Valida qualidade | Não escreve dados |
| `SilverJob` | Orquestra o pipeline | Não contém lógica de negócio |

### 4. Funções máx. ~20 linhas, máx. 2 níveis de indentação

Extração de funções privadas nomeadas em vez de comentários:

```python
# ERRADO — comentário explica bloco
def transform(self, df):
    # deduplicar por natural key
    window = Window.partitionBy(...)
    df = df.withColumn("_rn", ...).filter(...)
    # verificar qualidade
    checker = DQChecker(...)
    ...

# CERTO — blocos viram funções
def transform(self, df):
    deduped = self._deduplicate(df)
    checked, results = checker.check(deduped)
    return self._add_metadata(checked), results
```

### 5. Pydantic BaseModel como contratos de dados

Cada camada tem seus próprios modelos Pydantic em `src/models/`:

```
models/raw/    → valida payloads da API antes de serializar para NDJSON
models/bronze/ → contrato do schema Bronze (usado em testes como referência)
models/silver/ → contrato do schema Silver com campos DQ
models/gold/   → contrato do Star Schema (fatos, dimensões, agregações)
```

`ConfigDict(extra="allow")` permite que APIs retornem campos extras sem falhar — resiliência a mudanças de schema upstream.

### 6. Dataclasses frozen para resultados de pipeline

`BronzeJobResult`, `SilverJobResult`, `GoldJobResult`, `ExtractionResult`, `LoadResult` são todos `@dataclass(frozen=True)`. Isso previne mutação acidental de resultados após o job completar — importante em pipelines onde o mesmo resultado é consumido por múltiplos componentes de logging/reporting.

### 7. Marker classes para dispatch de write strategy

Em vez de strings ou booleans para escolher a estratégia de escrita Delta:

```python
# ERRADO — string magic
if transformer.write_strategy == "scd2": ...

# CERTO — type dispatch
if isinstance(transformer, Scd2GoldTransformer): ...
elif isinstance(transformer, AggGoldTransformer): ...
```

Adicionar uma nova estratégia de escrita = nova marker class. O `_execute` do `GoldJob` continua fechado para modificação quando apenas um novo transformador do tipo existente é adicionado.

## Consequências

**Positivas:**
+ Novos domínios adicionados sem modificar jobs existentes — Open/Closed por composição
+ Cada componente testável em isolamento — DI elimina dependências implícitas
+ ABCs detectam contratos quebrados antes de qualquer Spark job rodar
+ `frozen=True` em dataclasses previne estados inconsistentes em pipelines longe de execução
+ Type dispatch via marker classes é legível e type-safe com mypy

**Negativas:**
- ABCs exigem herança — menos flexíveis que Protocols para integração com bibliotecas externas
- Injetar SparkSession em todo job significa que o entry point precisa criar e distribuir o Spark context
- Mais arquivos por domínio (um transformer, um __init__, um test file por camada)

## Melhorias Futuras

1. **Factory pattern para transformadores:** `TransformerFactory.create(domain, layer)` para simplificar entry points
2. **Protocol para DeltaRepository:** permite trocar por implementação em memória em testes de integração mais rápidos
3. **TypeVar bounds para generics:** `class BaseJob(Generic[T: GoldTransformer])` para type safety mais precisa nos jobs
