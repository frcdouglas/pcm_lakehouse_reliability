# Plataforma Integrada de Confiabilidade e Planejamento de Manutenção (PCM)

> Repositório em desenvolvimento ativo. Consulte o [PROJECT_GUIDE.md](PROJECT_GUIDE.md) para acompanhar o roteiro técnico completo (Arquitetura Medallion no Databricks, CI/CD com GitHub Actions & DABs e Analytics no Power BI `.pbip`).

---

## Decisões de Engenharia de Dados (Destaques Técnicos)

### 1. Ingestão Idempotente na Bronze (`COPY INTO`)
Em vez de `df.write.mode("append")` puro (que duplicaria linhas caso o mesmo arquivo fosse lido novamente) ou `overwrite` (que apagaria o histórico bruto), a camada Bronze (`src/bronze/01_ingest_bronze.py`) utiliza o comando nativo **`COPY INTO`** do Databricks Delta Lake sobre Volumes do Unity Catalog:
- O log transacional (`_delta_log`) rastreia automaticamente quais arquivos físicos já foram ingeridos (`equipamentos*.csv`, `ordens_manutencao*.csv`, `custos_falhas*.json`).
- Reexecuções sobre arquivos já processados resultam em **0 linhas duplicadas**, enquanto novos lotes depositados no Volume são carregados incrementalmente com `_ingestion_timestamp` e `_source_file` (`_metadata.file_path`).

### 2. Upsert Incremental com Podagem de Janela Móvel de 3 Meses (`MERGE INTO` + `CLUSTER BY`)
Para evitar *Full Table Scans* custosos conforme o histórico de manutenção cresce ao longo dos anos, as camadas Silver (`src/silver/02_transform_silver.sql`) e Gold (`src/gold/03_model_gold.sql`) combinam três técnicas de performance no Delta Lake:
1. **Janela Móvel com Fallback de *Cold Start***:
   - Calcula dinamicamente `dt_corte = COALESCE(ADD_MONTHS(MAX(data_abertura), -3), '1900-01-01')`.
   - Na **1ª execução (tabela vazia)**, carrega automaticamente todo o histórico (24 meses); nas **execuções diárias seguintes**, processa apenas os **últimos 3 meses** (janela suficiente para capturar todo o ciclo de vida `Backlog` → `Em Execução` → `Concluída`).
2. **Podagem Dupla (*Source & Target File Pruning*) + *Liquid Clustering***:
   - As tabelas transacionais utilizam **`CLUSTER BY (data_abertura)`** / **`CLUSTER BY (data_abertura_date)`** (Liquid Clustering do Delta Lake).
   - O filtro `>= dt_corte` é aplicado tanto na leitura da origem (`USING`) quanto explicitamente no predicado de junção do destino (`ON tgt.id_om = src.id_om AND tgt.data_abertura >= src.dt_corte`), permitindo ao motor Catalyst e ao *Delta Data Skipping* ignorar todos os arquivos Parquet históricos anteriores a 3 meses.
3. **Preservação de *Surrogate Keys* (`gold.dim_equipamento`)**:
   - O `MERGE INTO` mantém inalterados os `sk_equipamento` já existentes e atribui novas chaves sequenciais (`max_sk + ROW_NUMBER()`) apenas para ativos inéditos.
