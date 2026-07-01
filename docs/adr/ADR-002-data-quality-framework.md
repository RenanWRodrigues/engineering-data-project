# ADR-002: Data Quality Framework — DQChecker, Severity Tiers, and Layer Blocking

## Status

Accepted

## Contexto

O projeto ingere dados de APIs públicas (FakeStore, DummyJSON, RandomUser) que podem retornar registros com campos ausentes, formatos inválidos ou valores inconsistentes. Antes de promover dados de Bronze para Silver e de Silver para Gold, precisamos:

1. **Detectar** registros inválidos sem descartar dados prematuramente
2. **Bloquear** a promoção de camada quando a qualidade está abaixo de um limiar aceitável
3. **Rastrear** quais regras falharam para cada registro — auditabilidade em nível de linha
4. **Manter observabilidade** — logs estruturados com métricas de qualidade por execução

Alternativas consideradas:
- **Great Expectations**: maduro, mas adiciona dependência pesada e requer uma store separada; não se integra nativamente com PySpark sem overhead de coleta
- **Deequ (Amazon)**: fortemente acoplado à AWS; requer Spark 2.x patterns
- **dbt tests**: adequado para SQL, mas fora do escopo (sem dbt neste projeto)
- **Framework próprio (escolhido)**: total controle sobre integração PySpark, API limpa, sem dependências externas além de structlog

## Decisão

### Componentes

#### `DQSeverity` — Três níveis de severidade

```
CRITICAL → bloqueia promoção se fail_rate > threshold (padrão: 50%)
WARNING  → marca o registro em _dq_flags e seta _is_valid=false, mas não bloqueia
INFO     → apenas observacional; sem efeito no _is_valid
```

**Justificativa dos 50% como threshold padrão:** Acima de 50% de falha em uma regra CRITICAL, mais da metade dos registros é inválida — não é seguro promover. O threshold é configurável via `Settings.dq_critical_fail_threshold`.

**Justificativa de não bloquear em WARNING:** campos opcionais (e.g., email com formato inválido) não devem bloquear o pipeline — devem ser sinalizados para que os analistas de negócio avaliem o impacto. Bloquear em todo WARNING produziria falsos positivos constantes.

#### `DQRule` — Contrato de regra

```python
DQRule(
    name="order_id_not_null",
    description="...",
    dimension=DQDimension.COMPLETENESS,
    severity=DQSeverity.CRITICAL,
    column_expression="order_id IS NOT NULL",
    error_message="...",
)
```

`column_expression` é uma expressão SQL Spark que retorna `True` quando o registro é **válido**. `NULL` é tratado como falha via `F.coalesce(expr, F.lit(False))`. Isso garante que campos ausentes falham explicitamente em vez de serem silenciosamente ignorados.

#### `DQChecker` — Motor de validação

**Otimização crítica:** todas as regras são avaliadas em um único `agg()` — uma única ação Spark por check. Sem múltiplos passes no DataFrame.

```python
# Uma ação para todas as N regras
row = tagged.agg(
    F.count("*"),
    F.sum(fail_rule_1), F.sum(fail_rule_2), ... F.sum(fail_rule_N)
).first()
```

#### `DQCriticalFailure` — Exception com contexto

A exception carrega `results: list[DQResult]` para que o `SilverJob` possa logar exatamente quais regras bloquearam a promoção, sem re-executar o check.

#### `_dq_flags` e `_is_valid` — Metadados por registro

- `_dq_flags: ARRAY<STRING>` — array com os nomes das regras que falharam. Permite filtros analíticos em registros inválidos sem re-checar.
- `_is_valid: BOOLEAN` — `false` apenas quando regra CRITICAL falha. Usado por transformadores Gold: `df.filter(col("_is_valid").isTrue())`.

### Onde DQ é aplicado

| Layer | Quando | Bloqueio |
|---|---|---|
| Raw → Bronze | Não | Não (Bronze aceita tudo) |
| Bronze → Silver | Sim, no `SilverTransformer.transform()` | CRITICAL bloqueia |
| Silver → Gold | Implícito, via `_valid_only()` filter | `_is_valid=false` excluídos |

**Por que não aplicar DQ na Bronze?** A Bronze layer é o "dado como veio da API". Bloquear na Bronze impediria auditoria dos dados originais. O registro bruto com o campo inválido deve ser preservado — a Silver é quem decide se ele é promovível.

### Rastreabilidade

`DQReportGenerator` em `shared/quality/report.py` combina schema validation + DQ rule results + referential integrity em um `DQReport` serializável. Implementado para uso futuro em pipelines de persistência de metadata de qualidade.

## Consequências

**Positivas:**
+ Uma única ação Spark por domain check — sem múltiplos passes
+ Registros não são descartados no Bronze — preservação máxima para auditoria
+ DQ configurável por threshold — evita pipelines frágeis que falham por 1 registro inválido
+ `_dq_flags` permite análise retroativa de qualidade em dados já promovidos
+ `DQCriticalFailure.results` permite logging estruturado de exatamente qual regra bloqueou

**Negativas:**
- `column_expression` é uma string SQL — não há type safety em tempo de compilação; typos só aparecem em runtime
- Threshold global por domain; não por regra individualmente (todas CRITICAL compartilham o mesmo threshold)
- `DQReportGenerator` ainda não está conectado ao pipeline — é uma capacidade disponível para uso futuro

## Melhorias Futuras

1. **Per-rule threshold:** permitir `DQRule(severity=CRITICAL, threshold=0.01)` — regras diferentes com thresholds diferentes
2. **DQ metadata store:** persistir `DQReport.to_dict()` em uma tabela Delta `silver.dq_audit_log` após cada run
3. **DQ dashboard:** conectar `dq_audit_log` ao Power BI para monitoramento de qualidade ao longo do tempo
