# Plataforma Integrada de Confiabilidade e Planejamento de Manutenção (PCM)

[![CI - Data Quality, SQL & Python Validation](https://github.com/frcdouglas/pcm_lakehouse_reliability/actions/workflows/ci_validation.yml/badge.svg)](https://github.com/frcdouglas/pcm_lakehouse_reliability/actions/workflows/ci_validation.yml)
![Databricks](https://img.shields.io/badge/Databricks-Unity%20Catalog%20%7C%20Serverless-FF3621?logo=databricks&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta%20Lake-Medallion%20Architecture-00ADD8?logo=deltalake&logoColor=white)
![Power BI](https://img.shields.io/badge/Power%20BI-.pbip%20%7C%20TMDL%20%7C%20DAX-F2C811?logo=powerbi&logoColor=black)
![Python](https://img.shields.io/badge/Python-3.10%2B%20%7C%20Pytest%20%7C%20Ruff-3776AB?logo=python&logoColor=white)

---

## 1. Problema de Negócio

Paradas não planejadas em equipamentos críticos drenam margem operacional, inflam custos emergenciais de peças/mão de obra e comprometem metas industriais de produção. Na maioria das plantas, os registros brutos de **Ordens de Manutenção (OM)** e falhas em sistemas ERP/CMMS (como SAP PM) sofrem com duplicidades, inconsistências de apontamento e baixa integração analítica — deixando o time de **PCM (Planejamento e Controle de Manutenção)** sem visibilidade confiável sobre **MTBF, MTTR, Backlog e modos de falha recorrentes**.

Esta plataforma resolve esse gargalo construindo um **Lakehouse Medallion ponta a ponta no Databricks** integrado a um **Modelo Semântico Star Schema versionado em código (`.pbip` / TMDL) no Power BI**, transformando apontamentos operacionais brutos em decisões acionáveis de engenharia de confiabilidade.

---

## 2. Arquitetura da Solução

```mermaid
flowchart LR
    subgraph SRC["Fontes Simuladas (SAP PM / CMMS)"]
        CSV1["equipamentos_raw.csv"]
        CSV2["ordens_manutencao_raw.csv"]
        JSON1["custos_falhas_raw.json"]
    end

    subgraph DBX["Databricks Lakehouse (Unity Catalog + Delta Lake)"]
        VOL[("UC Volume<br/>bronze.raw_landing")]
        BRZ[("Camada Bronze<br/>COPY INTO Idempotente<br/>+ Metadados Auditoria")]
        SLV[("Camada Silver<br/>QUALIFY Dedup + Quarentena<br/>CLUSTER BY + MERGE (3m)")]
        GLD[("Camada Gold<br/>Star Schema Kimball<br/>+ vw_backlog_semanal")]
    end

    subgraph BI["Analytics & Governança (BI as Code)"]
        PBI["Power BI Project (.pbip / TMDL)<br/>Query Folding + 30 Medidas DAX"]
        SVC["Power BI Service<br/>Scheduled Refresh + RLS por Planta"]
    end

    subgraph DEVOPS["Engenharia & CI/CD"]
        GHA["GitHub Actions<br/>Ruff + SQLFluff + Pytest"]
        DAB["Databricks Asset Bundles<br/>(databricks.yml Serverless)"]
    end

    CSV1 & CSV2 & JSON1 --> VOL --> BRZ --> SLV --> GLD
    GLD -->|"Serverless SQL Warehouse<br/>(ou Fallback Parquet)"| PBI --> SVC
    GHA --> DAB -.->|"Deploy Automatizado"| DBX
    GHA -.->|"Versionamento Texto TMDL"| PBI
```

---

## 3. Decisões Técnicas de Engenharia

| Decisão Técnica | Por que foi adotada? |
| :--- | :--- |
| **Arquitetura Medallion + `COPY INTO` na Bronze** | Em vez de `overwrite` (que destrói histórico) ou `append` cego (que duplica arquivos reprocessados), o comando nativo `COPY INTO` registra no `_delta_log` quais arquivos já foram lidos do Volume do Unity Catalog, garantindo **idempotência física** com `_ingestion_timestamp` e `_metadata.file_path`. |
| **Upsert Incremental com Podagem de 3 Meses (`MERGE INTO` + `CLUSTER BY`)** | Um `MERGE INTO` sem filtro faz *Full Table Scan* na origem e no destino. Aplicamos **Liquid Clustering (`CLUSTER BY`)** por data de abertura e calculamos uma janela móvel dinâmica de **3 meses** (`ADD_MONTHS(MAX(data), -3)` com *fallback* automático `1900-01-01` na 1ª carga), injetando a data de corte tanto no `USING` quanto na cláusula `ON` (*Source & Target File Pruning*). |
| **Data Quality com Quarentena Auditável (`silver.quarantine_ordens`)** | Registros com `tempo_parada_horas < 0`, `data_encerramento < data_abertura` ou tags inexistentes não são descartados silenciosamente: são desviados para uma tabela de quarentena com `motivo_rejeicao` carimbado para auditoria junto à operação. |
| **Star Schema Puro + Preservação de *Surrogate Keys* na Gold** | O `MERGE INTO` da `gold.dim_equipamento` mantém intactos os `sk_equipamento` históricos e atribui chaves sequenciais (`max_sk + ROW_NUMBER()`) apenas para novos ativos. Ambas as tabelas fato compartilham `dim_equipamento` e `dim_calendario` em relacionamentos `1:N` de direção única, eliminando filtros bidirecionais custosos no motor VertiPaq. |
| **BI as Code com `.pbip` e TMDL** | Salvar o projeto Power BI em formato `.pbip` / **TMDL** expõe as 5 tabelas, 4 relacionamentos, 6 parâmetros M, **30 medidas DAX** e **3 perfis de RLS** em arquivos de texto legíveis no Git, permitindo revisão de código (Pull Requests) também na camada de BI. |
| **CI/CD com `SQLFluff`, `Ruff`, `Pytest` e DABs** | A cada push/PR, o GitHub Actions valida o padrão de sintaxe Spark SQL (`dialect = databricks`), a qualidade Python, testa matematicamente as fórmulas da norma **ABNT NBR 5462** contra a camada Gold e empacota o deploy Serverless via **Databricks Asset Bundles (`databricks.yml`)**. |

---

## 4. Modelagem Star Schema e KPIs de Confiabilidade (NBR 5462)

### 4.1 Modelo Estrela (`workspace.gold`)

```mermaid
erDiagram
    DIM_EQUIPAMENTO ||--o{ FATO_ORDENS_MANUTENCAO : "sk_equipamento (1:N)"
    DIM_CALENDARIO ||--o{ FATO_ORDENS_MANUTENCAO : "data -> data_abertura_date (1:N)"
    DIM_EQUIPAMENTO ||--o{ FATO_CUSTOS_MANUTENCAO : "sk_equipamento (1:N)"
    DIM_CALENDARIO ||--o{ FATO_CUSTOS_MANUTENCAO : "data -> data_abertura_date (1:N)"

    DIM_EQUIPAMENTO {
        int sk_equipamento PK
        string tag_equipamento
        string familia
        string criticidade
        int ordem_criticidade
        string area_planta
        double horas_operacao_padrao_dia
    }
    DIM_CALENDARIO {
        int sk_data
        date data PK
        int ano
        string trimestre
        string ano_mes
        int semana_iso
        boolean flag_dia_util
    }
    FATO_ORDENS_MANUTENCAO {
        string id_om PK
        int sk_equipamento FK
        date data_abertura_date FK
        string tipo_manutencao
        string classe_manutencao
        string status
        double tempo_parada_horas
        double horas_estimadas_hh
        boolean flag_concluida_no_prazo
        decimal custo_total
        string codigo_modo_falha
    }
    FATO_CUSTOS_MANUTENCAO {
        string id_apontamento PK
        string id_om
        int sk_equipamento FK
        date data_abertura_date FK
        string centro_custo
        decimal custo_mao_de_obra
        decimal custo_materiais_pecas
        decimal custo_total
        string codigo_modo_falha
    }
```

### 4.2 Principais Fórmulas de Engenharia (Testadas em `pytest` e Implementadas em DAX)

- **MTBF (*Mean Time Between Failures* / Tempo Médio Entre Falhas):**
  $$\text{MTBF} = \frac{\text{Horas Disponíveis} - \text{Tempo Total de Parada Corretiva}}{\text{Nº de Falhas Corretivas}}$$

- **MTTR (*Mean Time To Repair* / Tempo Médio Para Reparo):**
  $$\text{MTTR} = \frac{\text{Tempo Total de Parada Corretiva}}{\text{Nº de Falhas Corretivas}}$$

- **Disponibilidade Física Inerente (%):**
  $$\text{Disponibilidade (\%)} = \frac{\text{MTBF}}{\text{MTBF} + \text{MTTR}} \times 100$$

- **Backlog de Manutenção (Semanas):**
  $$\text{Backlog (Semanas)} = \frac{\sum \text{Horas Estimadas (HH) em Aberto}}{\text{Capacidade Semanal da Equipe (320 HH por Planta)}}$$

---

## 5. Painel Analítico no Power BI (3 Páginas Focadas)

O projeto [`powerbi/painel_pcm.pbip`](powerbi/painel_pcm.pbip) estrutura a tomada de decisão em três níveis complementares (detalhes completos de governança, *Scheduled Refresh* e **RLS por Planta** em [`powerbi/docs_service_rls.md`](powerbi/docs_service_rls.md)):

1. **Página 1 — Visão Executiva e Confiabilidade:**
   - *KPI Cards:* `MTBF (h)`, `MTTR (h)`, `Disponibilidade Física %` e `Custo Total Manutenção (R$)` com variações `MoM %` (`DATEADD`) e `YoY %` (`SAMEPERIODLASTYEAR`).
   - Tendência mensal de disponibilidade vs. horas de parada corretiva e Matriz de Criticidade ABC (`A → B → C`).
2. **Página 2 — Planejamento e Backlog (PCM):**
   - Evolução semanal da carteira aberta em semanas equivalentes comparada à faixa ideal de engenharia (`2,0` a `4,0 semanas`), funil de OMs por status (`Backlog`, `Em Execução`, `Concluída`), mix `% Manutenção Planejada vs. Corretiva` e `Aderência à Preventiva %`.
3. **Página 3 — Análise de Falhas e Custos (*Drill-through*):**
   - **Gráfico de Pareto FMEA (80/20)** com curva acumulada dinâmica (`Parada Corretiva Acumulada Pareto %`), abertura de custos (`Mão de Obra vs. Materiais/Peças`) e tabela analítica detalhada por `Tag` de ativo.

> **Capturas de Tela e Demonstração Interativa:**
> *(Adicione os prints e o GIF de navegação em `docs/architecture/` após publicar o layout visual)*
> - `docs/architecture/01_visao_executiva.png`
> - `docs/architecture/02_planejamento_backlog.png`
> - `docs/architecture/03_pareto_falhas_custos.png`
> - `docs/architecture/demo_interativa_pcm.gif`

---

## 6. Impacto de Negócio Simulado (Resultados Obtidos nos Dados)

A execução do pipeline sobre o histórico de **24 meses (`2025–2026`, 60 ativos em 3 plantas e 2.399 OMs válidas)** revelou diagnósticos claros para a gestão industrial:

- **Foco nos "Vilões de Confiabilidade" (Criticidade A):** Identificou-se que apenas **3 bombas centrífugas de Criticidade A (`BOM-001`, `BOM-002` e `BOM-003`)** na *Planta Sul - Beneficiamento* concentraram **43,1% de todo o tempo de parada corretiva no 4º trimestre de 2026**, permitindo redirecionar imediatamente o plano preventivo e o estoque estratégico de sobressalentes.
- **Princípio de Pareto FMEA Confirmado (82,8%):** Dos 8 modos de falha monitorados, os **4 principais** (*Vazamento em Selo Mecânico*, *Desgaste Prematuro de Rolamento*, *Superaquecimento Elétrico* e *Desalinhamento/Vibração*) responderam por **82,8% das horas de indisponibilidade corretiva**, justificando treinamento focado de alinhamento a laser e lubrificação preditiva.
- **Proteção dos Indicadores via Data Quality:** A camada Silver deduplicou **78 registros repetidos**, recuperou **25 tags com ruído de formatação** (`UPPER(TRIM())`) e bloqueou **32 OMs inconsistentes** na tabela `silver.quarantine_ordens` (paradas negativas, encerramentos anteriores à abertura e ativos órfãos) que distorceriam o cálculo oficial de `MTTR` (`10,46 h`) e `Disponibilidade Física` (`99,19%`).

---

## 7. Estrutura do Repositório

```text
pcm-lakehouse-reliability/
├── .github/workflows/
│   ├── ci_validation.yml            # CI: Lint Python (Ruff), SQL (SQLFluff) e Testes (Pytest)
│   └── cd_deploy.yml                # CD: Quality Gate + Deploy Databricks Asset Bundles
├── data_generator/
│   └── generate_mock_data.py        # Gerador sintético determinístico (seed=42) SAP PM / CMMS
├── src/
│   ├── bronze/
│   │   └── 01_ingest_bronze.py      # Ingestão Delta Lake via COPY INTO + Unity Catalog Volumes
│   ├── silver/
│   │   └── 02_transform_silver.sql  # Limpeza, Quarentena, Liquid Clustering e MERGE (3 meses)
│   ├── gold/
│   │   ├── 03_model_gold.sql        # Star Schema Kimball + Surrogate Keys estáveis + View Backlog
│   │   └── export_local_gold.py     # Exportador Parquet local (contingência offline p/ Power BI)
│   └── utils/
│       └── kpi_calculations.py      # Fórmulas oficiais NBR 5462 testadas no CI
├── tests/
│   ├── test_data_generator.py       # Testes de schema, Pareto e anomalias controladas
│   └── test_kpi_calculations.py     # Testes unitários de KPIs e contrato end-to-end da Gold
├── powerbi/
│   ├── painel_pcm.pbip              # Projeto Power BI versionado em texto
│   ├── painel_pcm.SemanticModel/    # Modelo Tabular TMDL (30 medidas DAX, Star Schema e RLS)
│   ├── painel_pcm.Report/           # Definição das 3 páginas analíticas
│   ├── tema_industrial_pcm.json     # Tema visual corporativo
│   └── docs_service_rls.md          # Documentação de publicação, Refresh Agendado e RLS
├── .env.example                     # Modelo de variáveis/secrets para conexão Databricks
├── .sqlfluff                        # Regras de lint SQL (dialect = databricks)
├── databricks.yml                   # Infraestrutura como Código (Databricks Asset Bundle Serverless)
├── pyproject.toml                   # Dependências e configuração do Ruff / Pytest
├── PROJECT_GUIDE.md                 # Roteiro técnico interno de desenvolvimento
└── README.md
```

---

## 8. Como Executar e Reproduzir o Projeto

### 8.1 Ambiente Local e Validação de Qualidade (CI)
```powershell
# 1. Criar e ativar o ambiente virtual
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -e ".[dev]"

# 2. Gerar dados brutos sintéticos (CSV/JSONL) e materializar Parquets locais da camada Gold
python data_generator/generate_mock_data.py
python src/gold/export_local_gold.py

# 3. Executar linters e suíte de testes automatizados
ruff check .
sqlfluff lint src/
pytest
```

### 8.2 Deploy e Execução no Databricks (Free Edition / Serverless)
```powershell
# 1. Autenticar via OAuth no navegador com o Databricks CLI
databricks auth login --host https://<SEU-WORKSPACE>.cloud.databricks.com --profile DEFAULT

# 2. Validar, implantar e executar o pipeline Medallion completo (Bronze -> Silver -> Gold)
databricks bundle validate -t dev
databricks bundle deploy -t dev
databricks bundle run pcm_medallion_pipeline -t dev
```

### 8.3 Consumo no Power BI Desktop
1. Abra [`powerbi/painel_pcm.pbip`](powerbi/painel_pcm.pbip) no **Power BI Desktop**.
2. Conecte diretamente ao **Serverless SQL Warehouse** (`ModoFonteDados = "DATABRICKS"`) informando seu *Personal Access Token* na aba **Token de Acesso Pessoal** — ou altere o parâmetro para `"LOCAL_PARQUET"` para trabalhar 100% offline.
3. Importe o tema [`powerbi/tema_industrial_pcm.json`](powerbi/tema_industrial_pcm.json) e siga o guia [`powerbi/docs_service_rls.md`](powerbi/docs_service_rls.md).
