# Guia de Orientação e Desenvolvimento do Projeto
**Plataforma Integrada de Confiabilidade e Planejamento de Manutenção (PCM)**

> Este documento é a referência central de arquitetura, regras de negócio e passo a passo técnico do projeto `pcm-lakehouse-reliability`. Consulte-o ao iniciar cada etapa de desenvolvimento para garantir consistência entre a engenharia de dados, automação CI/CD e camada analítica no Power BI.

---

## 1. Visão Geral e Objetivo de Negócio

- **Problema:** Paradas não planejadas geram alto custo operacional e perda produtiva, enquanto dados brutos dispersos em sistemas ERP/CMMS (como SAP PM) dificultam a visibilidade sobre backlog, aderência preventiva e modos de falha críticos.
- **Objetivo:** Transformar dados brutos de **Ordens de Manutenção (OM)**, **paradas de equipamentos** e **apontamentos de falhas/custos** em indicadores confiáveis de engenharia de manutenção (**MTBF, MTTR, Disponibilidade Física, Backlog e Custos**).
- **Resultados Esperados:**
  - Redução do tempo de inatividade não planejada via priorização baseada em criticidade (ABC) e Pareto de modos de falha (FMEA).
  - Apoio direto ao time de PCM na programação semanal, controle de backlog, planejamento de compras de peças e alocação de mão de obra.

---

## 2. Arquitetura da Solução

O projeto adota a **Arquitetura Medallion (Bronze → Silver → Gold)** sobre **Delta Lake no Databricks**, versionada via **Git**, automatizada com **GitHub Actions + Databricks Asset Bundles (DABs)** e consumida por um modelo semântico **Star Schema no Power BI (`.pbip`)**.

```mermaid
flowchart TD
    A["Fontes Simuladas (ERP / SAP PM)<br/>CSV & JSON Brutos"] --> B["Databricks - Camada Bronze<br/>Delta Lake + Metadados de Ingestão"]
    B -->|"SQL / PySpark + Data Quality"| C["Databricks - Camada Silver<br/>Limpeza, Tipagem, Deduplicação e Regras"]
    C -->|"SQL / Modelagem Dimensional"| D["Databricks - Camada Gold<br/>Star Schema + Views de Engenharia"]
    D -->|"Conector Databricks / Parquet"| E["Power BI (.pbip) & Service<br/>Modelo Semântico, DAX, Dashboards & RLS"]
    F["GitHub Actions + DABs"] -.->|"CI: sqlfluff, ruff, pytest<br/>CD: Deploy Notebooks & Jobs"| B
    F -.-> C
    F -.-> D
    F -.->|"Versionamento Texto (.pbip)"| E
```

---

## 3. Estrutura Alvo do Repositório

```text
pcm-lakehouse-reliability/
├── .github/
│   └── workflows/
│       ├── ci_validation.yml        # Lint de SQL (sqlfluff), Python (ruff) e testes unitários (pytest)
│       └── cd_deploy.yml            # Deploy automatizado de notebooks/jobs via Databricks Asset Bundles
├── data_generator/
│   ├── generate_mock_data.py        # Gerador de dados sintéticos (com anomalias controladas p/ teste Silver)
│   └── sample_data/                 # (Opcional/Gitignored ou amostra leve) CSV/JSON gerados
├── src/
│   ├── bronze/
│   │   └── 01_ingest_bronze.py      # Ingestão bruta CSV/JSON -> Delta c/ _ingestion_timestamp e _source_file
│   ├── silver/
│   │   └── 02_transform_silver.sql  # Limpeza, deduplicação (QUALIFY ROW_NUMBER), Data Quality e enriquecimento
│   ├── gold/
│   │   └── 03_model_gold.sql        # Star Schema (dims, fatos) e vw_backlog_semanal
│   └── utils/
│       └── kpi_calculations.py      # Funções auxiliares de KPIs testáveis no CI (MTBF, MTTR, Disponibilidade)
├── tests/
│   └── test_kpi_calculations.py     # Testes unitários validados a cada Pull Request
├── powerbi/
│   ├── painel_pcm.pbip              # Projeto Power BI versionável em texto (TMDL/BIM + relatórios)
│   └── docs_service_rls.md          # Guia de publicação Workspace Dev/Prod, Refresh, Credenciais e RLS
├── docs/
│   └── architecture/                # Diagramas, prints e GIFs para o README
├── .sqlfluff                        # Configuração do linter SQL (dialeto Databricks/SparkSQL)
├── pyproject.toml                   # Dependências Python, configuração do ruff e pytest
├── databricks.yml                   # Configuração do Databricks Asset Bundle (DAB)
├── PROJECT_GUIDE.md                 # Este guia de orientação do desenvolvimento
└── README.md                        # Apresentação executiva e técnica do portfólio ("Fator Uau")
```

---

## 4. Domínio de Dados e Modelagem

### 4.1 Entidades e Atributos Principais

1. **Ativos / Equipamentos (`dim_equipamento`)**
   - `sk_equipamento` (Surrogate Key na Gold) / `tag_equipamento` (Business Key, ex.: `BOM-001`, `CMP-014`)
   - `descricao`, `familia` (`Bomba`, `Motor`, `Compressor`, `Esteira`)
   - `criticidade` (`A`, `B`, `C`)
   - `area_planta` (ex.: `Planta Norte - Britagem`, `Planta Sul - Beneficiamento`, `Utilidades`)
   - `fabricante`, `data_instalacao`, `horas_operacao_padrao_dia`

2. **Ordens de Manutenção (`fato_ordens_manutencao`)**
   - `id_om` (Chave da Ordem)
   - `tag_equipamento` / `sk_equipamento`
   - `tipo_manutencao` (`Corretiva`, `Preventiva`, `Preditiva`)
   - `prioridade` (`1 - Emergência`, `2 - Alta`, `3 - Média`, `4 - Baixa`)
   - `data_abertura`, `data_inicio`, `data_encerramento`, `data_programada` (útil p/ cálculo de aderência à preventiva)
   - `tempo_parada_horas` (horas de indisponibilidade do ativo)
   - `duracao_intervencao_horas` (calculada na Silver: diferença entre início e encerramento)
   - `horas_estimadas_hh` (esforço planejado para cálculo do Backlog em semanas)
   - `status` (`Backlog`, `Em Execução`, `Concluída`)

3. **Apontamentos de Falhas e Custos (`fato_custos_manutencao`)**
   - `id_apontamento` / `id_om`
   - `centro_custo`
   - `custo_mao_de_obra`, `custo_materiais_pecas`, `custo_total`
   - `codigo_modo_falha` e `descricao_modo_falha` (FMEA básico: ex.: `FAL-01 Desgaste de Rolamento`, `FAL-02 Vazamento de Selo Mecânico`, `FAL-03 Superaquecimento Elétrico`, `FAL-04 Desalinhamento`, etc.)

4. **Calendário (`dim_calendario`)**
   - `data`, `ano`, `trimestre`, `mes`, `nome_mes`, `ano_mes`, `semana_iso`, `dia_util`.

5. **Visão de Planejamento (`gold.vw_backlog_semanal`)**
   - Consolidação de OMs abertas (`Backlog` / `Em Execução`) agrupadas por semana, área/planta, família e criticidade, comparando horas em aberto vs. capacidade semanal da equipe.

### 4.2 Regras para Geração de Dados Sintéticos Realistas
Para que o dashboard conte uma história de negócio convincente e permita testar a camada Silver:
- **Padrão de Negócio (Insight Simulado):** Concentrar propositalmente ~40–45% do tempo de parada corretiva em **3 bombas de Criticidade A** com modos de falha recorrentes (ex.: Selo Mecânico e Rolamento), gerando um gráfico de Pareto claro (80/20).
- **Sujeira Controlada (Teste de Data Quality na Bronze → Silver):**
  - Inserir ~2% de registros duplicados de OMs (com timestamps distintos).
  - Inserir registros inválidos para quarentena/filtragem (ex.: `data_encerramento < data_abertura`, `tempo_parada_horas < 0`, tags inexistentes ou com espaços/caixa mista como `" bom-001 "`, valores nulos em custos).

---

## 5. Roteiro Passo a Passo de Desenvolvimento

### Fase 1 — Setup Inicial, Ambiente e Padrões de Qualidade
1. Inicializar repositório Git, `.gitignore` (ignorando `.venv`, `__pycache__`, caches locais do Power BI como `cache.abf`, dados pesados locais).
2. Criar ambiente virtual Python e configurar `pyproject.toml` (ou `requirements.txt`) com: `faker`, `pandas`, `pyarrow`, `ruff`, `sqlfluff`, `pytest`.
3. Configurar `.sqlfluff` com `dialect = databricks` para padronizar todo o código SQL desde o primeiro arquivo.

### Fase 2 — Gerador de Dados Sintéticos (`data_generator/`)
1. Desenvolver `data_generator/generate_mock_data.py` com `seed` fixa (reprodutibilidade 100%).
2. Gerar arquivos brutos simulando extrações de ERP/CMMS:
   - `equipamentos_raw.csv`
   - `ordens_manutencao_raw.csv`
   - `custos_falhas_raw.json`
3. Incluir tanto o padrão estatístico realista (Pareto, sazonalidade, backlog) quanto anomalias controladas para demonstrar o valor da camada Silver.
4. *(Dica p/ Power BI Local)*: Incluir opção no script (ou script auxiliar de exportação local via DuckDB/PySpark) para materializar as tabelas Gold em Parquet/CSV caso o Databricks Community não possua SQL Warehouse ativo no momento do consumo pelo Power BI Desktop.

### Fase 3 — Engenharia de Dados no Databricks (`src/`)
1. **Camada Bronze (`src/bronze/01_ingest_bronze.py`)**:
   - Leitura dos arquivos brutos CSV/JSON a partir de Volumes do Unity Catalog (`/Volumes/<catalog>/bronze/raw_landing`).
   - Ingestão incremental idempotente via **`COPY INTO`** do Delta Lake (`equipamentos*.csv`, `ordens_manutencao*.csv`, `custos_falhas*.json`), evitando duplicação de arquivos já processados nas tabelas `bronze.equipamentos_raw`, `bronze.ordens_raw` e `bronze.custos_raw`.
   - Adição obrigatória de metadados técnicos: `_ingestion_timestamp` (`current_timestamp()`) e `_source_file` (`_metadata.file_path`).
2. **Camada Silver (`src/silver/02_transform_silver.sql`)**:
   - Estratégia incremental otimizada: `CREATE TABLE IF NOT EXISTS ... USING DELTA CLUSTER BY (data_abertura)` + **`MERGE INTO`** com **janela móvel dos últimos 3 meses** (`ADD_MONTHS(MAX(data_abertura), -3)` e fallback `1900-01-01` na carga inicial) aplicada na origem (`USING`) e na cláusula `ON` (*Target File Pruning*).
   - Padronização de strings (`UPPER(TRIM(tag_equipamento))`), conversão explícita de datas/timestamps e tratamento de nulos (`COALESCE`).
   - Deduplicação determinística na origem do merge com `QUALIFY ROW_NUMBER() OVER (PARTITION BY id_om ORDER BY _ingestion_timestamp DESC) = 1`.
   - Regras de Data Quality com auditoria incremental em `silver.quarantine_ordens`:
     - `data_encerramento IS NULL OR data_encerramento >= data_abertura`
     - `tempo_parada_horas >= 0`
     - Integridade referencial com `silver.equipamentos` (tags válidas).
   - Enriquecimento: categorização padronizada de modos de falha e cálculo de `duracao_intervencao_horas`.
3. **Camada Gold (`src/gold/03_model_gold.sql`)**:
   - Construção do Star Schema otimizado para BI com estratégia híbrida Kimball + *Liquid Clustering*:
     - `gold.dim_equipamento` (`MERGE INTO` com preservação de Surrogate Keys `sk_equipamento` existentes)
     - `gold.dim_calendario` (`CREATE OR REPLACE TABLE` determinística via `SEQUENCE`)
     - `gold.fato_ordens_manutencao` (`CLUSTER BY (data_abertura_date)` + `MERGE INTO` por `id_om` limitado aos últimos 3 meses)
     - `gold.fato_custos_manutencao` (`CLUSTER BY (data_abertura_date)` + `MERGE INTO` por `id_apontamento` limitado aos últimos 3 meses)
     - `gold.vw_backlog_semanal` (`CREATE OR REPLACE VIEW`)

### Fase 4 — CI/CD e Databricks Asset Bundles (`.github/workflows/` & `databricks.yml`)
1. Criar módulo Python `src/utils/kpi_calculations.py` com funções puras de engenharia de confiabilidade (MTBF, MTTR, Disponibilidade, Backlog em semanas) e testes em `tests/test_kpi_calculations.py`.
2. Configurar `.github/workflows/ci_validation.yml` (disparado em `push` e `pull_request`):
   - Lint de Python com `ruff check`.
   - Lint de SQL com `sqlfluff lint src/`.
   - Execução de testes unitários com `pytest` (incluindo validação rápida do gerador de dados).
3. Configurar `databricks.yml` (Databricks Asset Bundle) definindo targets `dev` e `prod` e o pipeline/job encadeando `01_ingest_bronze` → `02_transform_silver` → `03_model_gold`.
4. Configurar `.github/workflows/cd_deploy.yml` executando `databricks bundle validate` e `databricks bundle deploy` (autenticado via GitHub Secrets).

### Fase 5 — Modelo Semântico, DAX e Dashboards no Power BI (`powerbi/`)
1. **Formato do Projeto**: Salvar como **Power BI Project (`.pbip`)** com formato TMDL/TMSL habilitado para versionar tabelas, relacionamentos, Power Query (M) e medidas DAX em texto puro no Git.
2. **Power Query**:
   - Conectar às tabelas `gold.*` (via conector Databricks parametrizado com `ServerHostname` e `HTTPPath`, ou fallback parametrizado para Parquet local de desenvolvimento).
   - Aplicar apenas renomeações amigáveis e tipagem final, preservando *Query Folding*.
3. **Modelagem Star Schema**:
   - Relacionamentos `1:N` com filtro de direção única (`Single`) das dimensões (`dim_equipamento`, `dim_calendario`) para as tabelas fato (`fato_ordens_manutencao`, `fato_custos_manutencao`).
   - Desabilitar *Auto Date/Time* do Power BI.
4. **Medidas DAX Obrigatórias**:
   - **MTBF (Horas):**
     $$\text{MTBF} = \frac{\text{Horas Disponíveis} - \text{Tempo Total de Parada Corretiva}}{\text{Nº de Falhas Corretivas}}$$
     *(Nota: Documentar claramente se o numerador usa Horas Operadas Efetivas ou Horas Totais Disponíveis do período e manter consistência com os testes unitários).*
   - **MTTR (Horas):**
     $$\text{MTTR} = \frac{\text{Tempo Total de Parada Corretiva}}{\text{Nº de Falhas Corretivas}}$$
   - **Disponibilidade Física (%):**
     $$\text{Disponibilidade} = \frac{\text{MTBF}}{\text{MTBF} + \text{MTTR}}$$
   - **% Manutenção Planejada vs. Corretiva:** Proporção de OMs Preventivas/Preditivas frente ao total.
   - **Backlog (Semanas):** `DIVIDE([Horas HH em Aberto], [Capacidade Semanal HH Equipe])`.
   - **Aderência à Preventiva (%):** % de OMs preventivas concluídas até a data programada.
   - **Custos & Time Intelligence:** Custo Total, Mão de Obra vs. Materiais, variações `MoM %` (`DATEADD(..., -1, MONTH)`) e `YoY %` (`SAMEPERIODLASTYEAR`).
5. **Construção das 3 Páginas do Dashboard**:
   - **Página 1 — Visão Executiva / Confiabilidade:** Cards principais (MTBF, MTTR, Disponibilidade %, Custo Total com YoY/MoM), tendência mensal de confiabilidade e Matriz de Criticidade (Criticidade A/B/C vs. Tempo de Parada e Custos).
   - **Página 2 — Planejamento e Backlog (PCM):** Evolução do Backlog em semanas (com linha de meta ideal, ex.: 2 a 4 semanas), funil/distribuição de OMs por status e indicador de Aderência ao Plano Preventivo.
   - **Página 3 — Análise de Falhas e Custos (Drill-through por Equipamento/Família):** Gráfico de Pareto de modos de falha (linha acumulada destacando os 80%), comparativo Custo Mão de Obra vs. Peças e tabela analítica detalhada por `Tag`.
6. **Governança no Power BI Service (`powerbi/docs_service_rls.md`)**:
   - Documentar fluxo de publicação em Workspaces (`PCM - Dev` e `PCM - Prod`).
   - Configuração de *Scheduled Refresh* e autenticação OAuth2 / Personal Access Token (PAT) no Databricks.
   - Regra de **RLS (Row-Level Security)** por `[area_planta]` (perfis simulados: *Gerente Planta Norte*, *Gerente Planta Sul*, *Diretoria Corporativa*).

### Fase 6 — Documentação de Portfólio (`README.md` — "Fator Uau")
1. **Problema de Negócio** (direto ao ponto, em ~3 linhas, focado em custo de indisponibilidade e eficiência do PCM).
2. **Diagrama de Arquitetura** (Mermaid/imagem limpa ponta a ponta).
3. **Decisões Técnicas Justificadas** (por que Medallion, Star Schema, SQL declarativo, `.pbip` em vez de `.pbix`, `sqlfluff` + DABs no GitHub Actions).
4. **Demonstração Visual** (prints das 3 páginas e GIF navegando pelos filtros e drill-through).
5. **Impacto de Negócio Simulado** (destaque quantitativo encontrado nos dados, ex.: *"3 bombas de criticidade A concentravam 42% do tempo de parada corretiva no trimestre..."*).
6. **Como Executar o Projeto** (instruções rápidas para rodar localmente, validar o CI e implantar no Databricks).

---

## 6. Checklist de Acompanhamento

Use esta seção para marcar o avanço das entregas:

- [x] Criação do Guia de Orientação do Projeto (`PROJECT_GUIDE.md`)
- [x] **Fase 1:** Estrutura de pastas, `.gitignore`, `pyproject.toml`, `.sqlfluff`
- [x] **Fase 2:** Script `generate_mock_data.py` gerando CSV/JSON com padrão Pareto + sujeira controlada
- [x] **Fase 3:** Scripts Databricks Bronze (`01_ingest_bronze`), Silver (`02_transform_silver.sql`) e Gold (`03_model_gold.sql`)
- [x] **Fase 4:** Testes unitários (`pytest`), workflows GitHub Actions (`ci_validation.yml`, `cd_deploy.yml`) e `databricks.yml`
- [ ] **Fase 5:** Projeto Power BI (`.pbip`), modelo Star Schema, medidas DAX, 3 páginas de dashboard e documentação Service/RLS
- [ ] **Fase 6:** `README.md` executivo finalizado com diagramas, decisões técnicas e resultados simulados

---

## 7. Convenções Técnicas do Projeto

- **Idioma de Negócio vs. Código:** Nomes de tabelas, colunas de negócio e medidas DAX em **Português claro e padronizado** (`snake_case` no SQL/Databricks, ex.: `tempo_parada_horas`; nomes legíveis no DAX, ex.: `MTBF (h)`, `Disponibilidade Física %`). Metadados técnicos de engenharia com prefixo underscore (`_ingestion_timestamp`, `_source_file`).
- **Qualidade SQL:** Palavras-chave em `UPPERCASE`, indentação de 4 espaços, CTEs nomeadas de forma semântica (compatível com `.sqlfluff`).
- **Reprodutibilidade:** Toda geração sintética deve usar `random.seed(42)` / `Faker.seed(42)` para garantir que os indicadores citados no `README.md` batam exatamente com os dados gerados por qualquer avaliador.
