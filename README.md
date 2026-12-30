# Desafio Databricks FT03 — Portal da Transparência do Governo Federal

Pipeline completo de dados públicos do Portal da Transparência (API v3 oficial),
no padrão **medalhão** (raw → bronze → silver → gold), sobre **Unity Catalog**,
com extração resiliente, carga incremental, regras de qualidade e dashboard
executivo.

## Visão geral

| Camada | Asset | O que faz |
| --- | --- | --- |
| Setup | `1.Setup` | Cria o schema `workspace.atividade_economica` e os volumes `raw`/`bronze`/`silver`/`gold` (só o volume `raw` é usado como landing zone — as demais camadas vivem como tabelas Delta no schema) |
| Raw | `2.Raw` | Extração da API → JSONs brutos **versionados** com metadados de proveniência (endpoint, parâmetros, `baixado_em`) em `/Volumes/workspace/atividade_economica/raw/transparencia` |
| Bronze | `3.Bronze` | Tabelas Delta `transparencia_*_bronze`: envelope aberto (1 linha por registro), colunas de proveniência, **nenhum valor alterado** — snapshot corrente por chave natural |
| Silver | `4.Silver` | Tratamento com funções modulares: padronização de colunas (SNAKE_CASE ASCII), conversões de tipo (moeda pt-BR → DECIMAL, datas → DATE, inteiros), structs achatados recursivamente, limpeza de textos, deduplicação por chave de negócio e **carga incremental por MERGE (upsert)** + verificação de qualidade pós-gravação |
| Gold | `5.Gold` | Star schema (`dim_*` / `fact_*`) e visões analíticas (`vw_*`) + células de análise das perguntas do desafio |
| BI | Dashboard "Portal da Transparência — Executivo Federal" | Consumo executivo das tabelas gold |

## Fontes de dados

Especificação oficial: https://api.portaldatransparencia.gov.br/v3/api-docs

| Fonte | Endpoint | Escopo |
| --- | --- | --- |
| Funções orçamentárias | `/despesas/funcional-programatica/funcoes` | Dimensão: 1 linha por função × ano (deduplicada na bronze) |
| Despesas por função | `/despesas/por-funcional-programatica` | **2014–2026**, 4 funções-alvo: saúde, educação, segurança pública e tecnologia (mapeada para 'Ciência e Tecnologia') |
| Convênios (repasses) | `/convenios` | Nível **estadual** (27 UFs), por função — 2002–2026 |
| Transferências fundo a fundo | `/despesas/transferencias` | **2024–2026**, por UF × mês; a resposta não traz campo de município — o ente é derivado do nome do favorecido na silver/gold |

### Pré-requisito: chave de API (gratuita)

Cadastre-se em https://portaldatransparencia.gov.br/api-de-dados/cadastrar-email.
O notebook `2.Raw` lê a chave do widget `CHAVE_API_TRANSPARENCIA`; se vier vazia
(execução via job), cai no secret scope — a chave **nunca** aparece no código.

## Extração resiliente (`2.Raw`)

* **Rate-limiting** no cliente: intervalo mínimo de 1s entre chamadas (respeita a cota da chave)
* **Retentativas** (5 tentativas) com **backoff exponencial** (5s → 10s → 20s...), honrando o header `Retry-After` quando a API envia
* Retenta em **429, 5xx e 520–524** (Cloudflare, comum em portais governamentais) e em erros de rede; timeout de 60s por chamada
* **Falha rápido** em 401/403 (chave ausente/inválida), repassando a mensagem da própria API
* Trava de segurança de **500 páginas** contra paginação infinita
* **Incremental e retomável**: anos/meses fechados são baixados só na 1ª execução (verificação por prefixo de arquivo) — se o job cair no meio, a reexecução retoma de onde parou; o ano/mês corrente é sempre rebaixado (a API revisa os valores em execução)
* Escopo verificado empiricamente: a API de despesas **não tem dados antes de 2014**

## Orquestração (job oficial)

O projeto tem **um único job**: `Transparência Raw-Gold` — multi-tarefa
encadeada por dependências que contempla o pipeline inteiro, da extração ao
modelo analítico: **raw → bronze → silver → gold** (notebooks 2, 3, 4 e 5).

* A task **raw** roda sem parâmetros: o widget chega vazio via job e o notebook lê a chave de API do secret scope `portal_transparencia`
* Se uma etapa falhar (ex.: a gold), `repair-run` refaz só a etapa afetada — as camadas que passaram não rodam de novo
* Jobs anteriores (`Ingestão Transparência Camada Raw`, só extração, e um job de transformação vazio) são **legados, sem uso** — o pipeline oficial vive inteiro no `Transparência Raw-Gold`

Ordem de execução manual: `1.Setup` (uma vez) → job `Transparência Raw-Gold`
(ou os notebooks na ordem 2 → 5, com a chave no widget do `2.Raw`).

## Time travel (histórico Delta)

Todas as tabelas das camadas bronze/silver/gold são **Delta** com log de transações
ativo — cada tabela pode ser consultada em qualquer versão:

```sql
DESCRIBE HISTORY workspace.atividade_economica.transparencia_despesas_silver
SELECT * FROM workspace.atividade_economica.transparencia_despesas_silver VERSION AS OF 0
SELECT * FROM workspace.atividade_economica.fact_despesas TIMESTAMP AS OF '2026-12-27 20:00:00'
```

Detalhes documentados nas células "Time travel" dos notebooks 3, 4 e 5:

* **Bronze e gold** (overwrite): 1 versão nova por execução
* **Silver** (MERGE incremental): cada carga gera uma versão que registra exatamente o que mudou (linhas atualizadas/inseridas) — a camada mais rica para auditoria
* Nunca foi rodado `VACUUM`, então todas as versões desde a criação permanecem acessíveis; para time travel de longo prazo, aumente `delta.logRetentionDuration` / `delta.deletedFileRetentionDuration` **antes** de rodar `VACUUM`
* O histórico completo de downloads da API (todas as revisões, todos os carimbos) permanece na camada raw

## Tabelas do projeto

Todas em `workspace.atividade_economica`:

* **Bronze**: `transparencia_{funcoes,despesas,convenios,transferencias}_bronze` (com colunas de proveniência `_arquivo_origem`, `endpoint`, `parametros`, `baixado_em`)
* **Silver**: `transparencia_{...}_silver` (tipos tratados, structs achatados, sem metadados de proveniência)
* **Gold**: `dim_{funcao,subfuncao,programa,acao,orgao,municipio,tipo_instrumento}`, `fact_{despesas,convenios,transferencias}` e visões `vw_*`
