-- =============================================================================
-- Camada Gold: Modelagem Dimensional Star Schema e Views de Engenharia (PCM)
-- Estrategia Hibrida Kimball + Performance Lakehouse:
--   * Dimensao Equipamento : MERGE INTO preservando Surrogate Keys estaveis
--   * Dimensao Calendario  : CREATE OR REPLACE TABLE (deterministica)
--   * Tabelas Fato         : CREATE TABLE IF NOT EXISTS ... CLUSTER BY (data)
--                            + MERGE INTO com janela movel de 3 meses
--                            (fallback automatico 1900-01-01 na 1a carga)
--                            e podagem de arquivos no destino (Target Pruning)
--   * Visao Operacional    : CREATE OR REPLACE VIEW
-- Dialeto: Databricks Spark SQL (Delta Lake / Unity Catalog)
-- =============================================================================

USE CATALOG workspace;
CREATE SCHEMA IF NOT EXISTS gold;

-- -----------------------------------------------------------------------------
-- 1. Dimensao Equipamento (gold.dim_equipamento)
-- Preserva sk_equipamento existentes e gera novas chaves sequenciais apenas
-- para ativos ineditos.
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS gold.dim_equipamento (
    sk_equipamento INT,
    tag_equipamento STRING,
    descricao STRING,
    familia STRING,
    criticidade STRING,
    ordem_criticidade INT,
    area_planta STRING,
    fabricante STRING,
    data_instalacao DATE,
    horas_operacao_padrao_dia DOUBLE
)
USING DELTA;

MERGE INTO gold.dim_equipamento AS tgt
USING (
    WITH max_chave AS (
        SELECT COALESCE(MAX(sk_equipamento), 0) AS max_sk
        FROM gold.dim_equipamento
    ),

    ativos_preparados AS (
        SELECT
            e.tag_equipamento,
            d.sk_equipamento AS sk_existente,
            e.descricao,
            e.familia,
            e.criticidade,
            CASE
                WHEN e.criticidade = 'A' THEN 1
                WHEN e.criticidade = 'B' THEN 2
                ELSE 3
            END AS ordem_criticidade,
            e.area_planta,
            e.fabricante,
            e.data_instalacao,
            e.horas_operacao_padrao_dia
        FROM silver.equipamentos AS e
        LEFT JOIN gold.dim_equipamento AS d
            ON e.tag_equipamento = d.tag_equipamento
    )

    SELECT
        COALESCE(
            a.sk_existente,
            CAST(
                m.max_sk + ROW_NUMBER() OVER (
                    PARTITION BY a.sk_existente IS NULL
                    ORDER BY a.tag_equipamento
                ) AS INT
            )
        ) AS sk_equipamento,
        a.tag_equipamento,
        a.descricao,
        a.familia,
        a.criticidade,
        a.ordem_criticidade,
        a.area_planta,
        a.fabricante,
        a.data_instalacao,
        a.horas_operacao_padrao_dia
    FROM ativos_preparados AS a
    CROSS JOIN max_chave AS m
) AS src
    ON tgt.tag_equipamento = src.tag_equipamento
WHEN MATCHED THEN
    UPDATE SET
        tgt.descricao = src.descricao,
        tgt.familia = src.familia,
        tgt.criticidade = src.criticidade,
        tgt.ordem_criticidade = src.ordem_criticidade,
        tgt.area_planta = src.area_planta,
        tgt.fabricante = src.fabricante,
        tgt.data_instalacao = src.data_instalacao,
        tgt.horas_operacao_padrao_dia = src.horas_operacao_padrao_dia
WHEN NOT MATCHED THEN
    INSERT (
        sk_equipamento,
        tag_equipamento,
        descricao,
        familia,
        criticidade,
        ordem_criticidade,
        area_planta,
        fabricante,
        data_instalacao,
        horas_operacao_padrao_dia
    )
    VALUES (
        src.sk_equipamento,
        src.tag_equipamento,
        src.descricao,
        src.familia,
        src.criticidade,
        src.ordem_criticidade,
        src.area_planta,
        src.fabricante,
        src.data_instalacao,
        src.horas_operacao_padrao_dia
    );

-- -----------------------------------------------------------------------------
-- 2. Dimensao Calendario (gold.dim_calendario)
-- Tabela deterministica gerada em memoria via Spark SQL SEQUENCE.
-- -----------------------------------------------------------------------------
CREATE OR REPLACE TABLE gold.dim_calendario AS
WITH datas_base AS (
    SELECT EXPLODE(SEQUENCE(DATE '2025-01-01', DATE '2026-12-31', INTERVAL 1 DAY)) AS data
)

SELECT
    CAST(DATE_FORMAT(data, 'yyyyMMdd') AS INT) AS sk_data,
    data,
    YEAR(data) AS ano,
    QUARTER(data) AS trimestre_num,
    CONCAT('T', CAST(QUARTER(data) AS STRING)) AS trimestre,
    CONCAT(CAST(YEAR(data) AS STRING), '-T', CAST(QUARTER(data) AS STRING)) AS ano_trimestre,
    MONTH(data) AS mes,
    CASE MONTH(data)
        WHEN 1 THEN 'Janeiro'
        WHEN 2 THEN 'Fevereiro'
        WHEN 3 THEN 'Março'
        WHEN 4 THEN 'Abril'
        WHEN 5 THEN 'Maio'
        WHEN 6 THEN 'Junho'
        WHEN 7 THEN 'Julho'
        WHEN 8 THEN 'Agosto'
        WHEN 9 THEN 'Setembro'
        WHEN 10 THEN 'Outubro'
        WHEN 11 THEN 'Novembro'
        WHEN 12 THEN 'Dezembro'
    END AS nome_mes,
    CASE MONTH(data)
        WHEN 1 THEN 'Jan'
        WHEN 2 THEN 'Fev'
        WHEN 3 THEN 'Mar'
        WHEN 4 THEN 'Abr'
        WHEN 5 THEN 'Mai'
        WHEN 6 THEN 'Jun'
        WHEN 7 THEN 'Jul'
        WHEN 8 THEN 'Ago'
        WHEN 9 THEN 'Set'
        WHEN 10 THEN 'Out'
        WHEN 11 THEN 'Nov'
        WHEN 12 THEN 'Dez'
    END AS nome_mes_abrev,
    DATE_FORMAT(data, 'yyyy-MM') AS ano_mes,
    YEAR(data) * 100 + MONTH(data) AS ano_mes_num,
    WEEKOFYEAR(data) AS semana_iso,
    CAST(DATE_TRUNC('WEEK', data) AS DATE) AS inicio_semana,
    DAYOFWEEK(data) AS dia_semana_num,
    DAYOFWEEK(data) NOT IN (1, 7) AS flag_dia_util
FROM datas_base;

-- -----------------------------------------------------------------------------
-- 3. Fato Ordens de Manutencao (gold.fato_ordens_manutencao)
-- Liquid Clustering por data_abertura_date + MERGE dos ultimos 3 meses
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS gold.fato_ordens_manutencao (
    id_om STRING,
    sk_equipamento INT,
    tag_equipamento STRING,
    sk_data_abertura INT,
    data_abertura_date DATE,
    data_abertura TIMESTAMP,
    data_programada DATE,
    data_inicio TIMESTAMP,
    data_encerramento TIMESTAMP,
    tipo_manutencao STRING,
    classe_manutencao STRING,
    prioridade STRING,
    status STRING,
    tempo_parada_horas DOUBLE,
    duracao_intervencao_horas DOUBLE,
    horas_estimadas_hh DOUBLE,
    flag_concluida_no_prazo BOOLEAN,
    flag_falha_corretiva INT,
    centro_custo STRING,
    custo_mao_de_obra DECIMAL(14, 2),
    custo_materiais_pecas DECIMAL(14, 2),
    custo_total DECIMAL(14, 2),
    codigo_modo_falha STRING,
    descricao_modo_falha STRING,
    categoria_falha STRING
)
USING DELTA
CLUSTER BY (data_abertura_date);

MERGE INTO gold.fato_ordens_manutencao AS tgt
USING (
    WITH janela_incremental AS (
        SELECT
            COALESCE(
                ADD_MONTHS(MAX(data_abertura_date), -3),
                DATE '1900-01-01'
            ) AS dt_corte_date,
            COALESCE(
                CAST(ADD_MONTHS(MAX(data_abertura_date), -3) AS TIMESTAMP),
                TIMESTAMP '1900-01-01 00:00:00'
            ) AS dt_corte_ts
        FROM gold.fato_ordens_manutencao
    ),

    ordens_janela AS (
        SELECT
            o.*,
            j.dt_corte_date
        FROM silver.ordens_manutencao AS o
        CROSS JOIN janela_incremental AS j
        WHERE o.data_abertura >= j.dt_corte_ts
    ),

    custos_por_om AS (
        SELECT
            cf.id_om,
            MAX(cf.centro_custo) AS centro_custo,
            CAST(SUM(cf.custo_mao_de_obra) AS DECIMAL(14, 2)) AS custo_mao_de_obra,
            CAST(SUM(cf.custo_materiais_pecas) AS DECIMAL(14, 2)) AS custo_materiais_pecas,
            CAST(SUM(cf.custo_total) AS DECIMAL(14, 2)) AS custo_total,
            MAX(cf.codigo_modo_falha) AS codigo_modo_falha,
            MAX(cf.descricao_modo_falha) AS descricao_modo_falha,
            MAX(cf.categoria_falha) AS categoria_falha
        FROM silver.custos_falhas AS cf
        INNER JOIN ordens_janela AS oj
            ON cf.id_om = oj.id_om
        GROUP BY cf.id_om
    )

    SELECT
        o.id_om,
        d.sk_equipamento,
        o.tag_equipamento,
        CAST(DATE_FORMAT(CAST(o.data_abertura AS DATE), 'yyyyMMdd') AS INT) AS sk_data_abertura,
        CAST(o.data_abertura AS DATE) AS data_abertura_date,
        o.data_abertura,
        o.data_programada,
        o.data_inicio,
        o.data_encerramento,
        o.tipo_manutencao,
        o.classe_manutencao,
        o.prioridade,
        o.status,
        o.tempo_parada_horas,
        o.duracao_intervencao_horas,
        o.horas_estimadas_hh,
        o.flag_concluida_no_prazo,
        CASE
            WHEN o.tipo_manutencao = 'Corretiva' AND o.status = 'Concluída' THEN 1
            ELSE 0
        END AS flag_falha_corretiva,
        COALESCE(c.centro_custo, 'CC-PENDENTE') AS centro_custo,
        COALESCE(c.custo_mao_de_obra, CAST(0.00 AS DECIMAL(14, 2))) AS custo_mao_de_obra,
        COALESCE(c.custo_materiais_pecas, CAST(0.00 AS DECIMAL(14, 2))) AS custo_materiais_pecas,
        COALESCE(c.custo_total, CAST(0.00 AS DECIMAL(14, 2))) AS custo_total,
        COALESCE(c.codigo_modo_falha, 'SEM-APONTAMENTO') AS codigo_modo_falha,
        COALESCE(c.descricao_modo_falha, 'Em Carteira / Sem Apontamento') AS descricao_modo_falha,
        COALESCE(c.categoria_falha, 'Em Carteira / Sem Apontamento') AS categoria_falha,
        o.dt_corte_date
    FROM ordens_janela AS o
    INNER JOIN gold.dim_equipamento AS d
        ON o.tag_equipamento = d.tag_equipamento
    LEFT JOIN custos_por_om AS c
        ON o.id_om = c.id_om
) AS src
    ON
        tgt.id_om = src.id_om
        AND tgt.data_abertura_date >= src.dt_corte_date
WHEN MATCHED THEN
    UPDATE SET
        tgt.sk_equipamento = src.sk_equipamento,
        tgt.tag_equipamento = src.tag_equipamento,
        tgt.sk_data_abertura = src.sk_data_abertura,
        tgt.data_abertura_date = src.data_abertura_date,
        tgt.data_abertura = src.data_abertura,
        tgt.data_programada = src.data_programada,
        tgt.data_inicio = src.data_inicio,
        tgt.data_encerramento = src.data_encerramento,
        tgt.tipo_manutencao = src.tipo_manutencao,
        tgt.classe_manutencao = src.classe_manutencao,
        tgt.prioridade = src.prioridade,
        tgt.status = src.status,
        tgt.tempo_parada_horas = src.tempo_parada_horas,
        tgt.duracao_intervencao_horas = src.duracao_intervencao_horas,
        tgt.horas_estimadas_hh = src.horas_estimadas_hh,
        tgt.flag_concluida_no_prazo = src.flag_concluida_no_prazo,
        tgt.flag_falha_corretiva = src.flag_falha_corretiva,
        tgt.centro_custo = src.centro_custo,
        tgt.custo_mao_de_obra = src.custo_mao_de_obra,
        tgt.custo_materiais_pecas = src.custo_materiais_pecas,
        tgt.custo_total = src.custo_total,
        tgt.codigo_modo_falha = src.codigo_modo_falha,
        tgt.descricao_modo_falha = src.descricao_modo_falha,
        tgt.categoria_falha = src.categoria_falha
WHEN NOT MATCHED THEN
    INSERT (
        id_om,
        sk_equipamento,
        tag_equipamento,
        sk_data_abertura,
        data_abertura_date,
        data_abertura,
        data_programada,
        data_inicio,
        data_encerramento,
        tipo_manutencao,
        classe_manutencao,
        prioridade,
        status,
        tempo_parada_horas,
        duracao_intervencao_horas,
        horas_estimadas_hh,
        flag_concluida_no_prazo,
        flag_falha_corretiva,
        centro_custo,
        custo_mao_de_obra,
        custo_materiais_pecas,
        custo_total,
        codigo_modo_falha,
        descricao_modo_falha,
        categoria_falha
    )
    VALUES (
        src.id_om,
        src.sk_equipamento,
        src.tag_equipamento,
        src.sk_data_abertura,
        src.data_abertura_date,
        src.data_abertura,
        src.data_programada,
        src.data_inicio,
        src.data_encerramento,
        src.tipo_manutencao,
        src.classe_manutencao,
        src.prioridade,
        src.status,
        src.tempo_parada_horas,
        src.duracao_intervencao_horas,
        src.horas_estimadas_hh,
        src.flag_concluida_no_prazo,
        src.flag_falha_corretiva,
        src.centro_custo,
        src.custo_mao_de_obra,
        src.custo_materiais_pecas,
        src.custo_total,
        src.codigo_modo_falha,
        src.descricao_modo_falha,
        src.categoria_falha
    );

-- -----------------------------------------------------------------------------
-- 4. Fato Custos e Falhas Detalhada (gold.fato_custos_manutencao)
-- Liquid Clustering por data_abertura_date + MERGE dos ultimos 3 meses
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS gold.fato_custos_manutencao (
    id_apontamento STRING,
    id_om STRING,
    sk_equipamento INT,
    tag_equipamento STRING,
    sk_data_abertura INT,
    data_abertura_date DATE,
    tipo_manutencao STRING,
    centro_custo STRING,
    custo_mao_de_obra DECIMAL(14, 2),
    custo_materiais_pecas DECIMAL(14, 2),
    custo_total DECIMAL(14, 2),
    codigo_modo_falha STRING,
    descricao_modo_falha STRING,
    categoria_falha STRING
)
USING DELTA
CLUSTER BY (data_abertura_date);

MERGE INTO gold.fato_custos_manutencao AS tgt
USING (
    WITH janela_incremental AS (
        SELECT
            COALESCE(
                ADD_MONTHS(MAX(data_abertura_date), -3),
                DATE '1900-01-01'
            ) AS dt_corte_date,
            COALESCE(
                CAST(ADD_MONTHS(MAX(data_abertura_date), -3) AS TIMESTAMP),
                TIMESTAMP '1900-01-01 00:00:00'
            ) AS dt_corte_ts
        FROM gold.fato_custos_manutencao
    )

    SELECT
        c.id_apontamento,
        c.id_om,
        d.sk_equipamento,
        o.tag_equipamento,
        CAST(DATE_FORMAT(CAST(o.data_abertura AS DATE), 'yyyyMMdd') AS INT) AS sk_data_abertura,
        CAST(o.data_abertura AS DATE) AS data_abertura_date,
        o.tipo_manutencao,
        c.centro_custo,
        c.custo_mao_de_obra,
        c.custo_materiais_pecas,
        c.custo_total,
        c.codigo_modo_falha,
        c.descricao_modo_falha,
        c.categoria_falha,
        j.dt_corte_date
    FROM silver.custos_falhas AS c
    INNER JOIN silver.ordens_manutencao AS o
        ON c.id_om = o.id_om
    CROSS JOIN janela_incremental AS j
    INNER JOIN gold.dim_equipamento AS d
        ON o.tag_equipamento = d.tag_equipamento
    WHERE o.data_abertura >= j.dt_corte_ts
) AS src
    ON
        tgt.id_apontamento = src.id_apontamento
        AND tgt.data_abertura_date >= src.dt_corte_date
WHEN MATCHED THEN
    UPDATE SET
        tgt.id_om = src.id_om,
        tgt.sk_equipamento = src.sk_equipamento,
        tgt.tag_equipamento = src.tag_equipamento,
        tgt.sk_data_abertura = src.sk_data_abertura,
        tgt.data_abertura_date = src.data_abertura_date,
        tgt.tipo_manutencao = src.tipo_manutencao,
        tgt.centro_custo = src.centro_custo,
        tgt.custo_mao_de_obra = src.custo_mao_de_obra,
        tgt.custo_materiais_pecas = src.custo_materiais_pecas,
        tgt.custo_total = src.custo_total,
        tgt.codigo_modo_falha = src.codigo_modo_falha,
        tgt.descricao_modo_falha = src.descricao_modo_falha,
        tgt.categoria_falha = src.categoria_falha
WHEN NOT MATCHED THEN
    INSERT (
        id_apontamento,
        id_om,
        sk_equipamento,
        tag_equipamento,
        sk_data_abertura,
        data_abertura_date,
        tipo_manutencao,
        centro_custo,
        custo_mao_de_obra,
        custo_materiais_pecas,
        custo_total,
        codigo_modo_falha,
        descricao_modo_falha,
        categoria_falha
    )
    VALUES (
        src.id_apontamento,
        src.id_om,
        src.sk_equipamento,
        src.tag_equipamento,
        src.sk_data_abertura,
        src.data_abertura_date,
        src.tipo_manutencao,
        src.centro_custo,
        src.custo_mao_de_obra,
        src.custo_materiais_pecas,
        src.custo_total,
        src.codigo_modo_falha,
        src.descricao_modo_falha,
        src.categoria_falha
    );

-- -----------------------------------------------------------------------------
-- 5. Visao Consolidada de Backlog Semanal para o Time de Planejamento (PCM)
-- -----------------------------------------------------------------------------
CREATE OR REPLACE VIEW gold.vw_backlog_semanal AS
WITH carteira_aberta AS (
    SELECT
        CAST(DATE_TRUNC('WEEK', f.data_abertura_date) AS DATE) AS inicio_semana_abertura,
        e.area_planta,
        e.familia,
        e.criticidade,
        f.tipo_manutencao,
        f.prioridade,
        f.status,
        COUNT(f.id_om) AS qtd_ordens_abertas,
        ROUND(SUM(f.horas_estimadas_hh), 2) AS horas_hh_em_aberto
    FROM gold.fato_ordens_manutencao AS f
    INNER JOIN gold.dim_equipamento AS e
        ON f.sk_equipamento = e.sk_equipamento
    WHERE f.status IN ('Backlog', 'Em Execução')
    GROUP BY
        CAST(DATE_TRUNC('WEEK', f.data_abertura_date) AS DATE),
        e.area_planta,
        e.familia,
        e.criticidade,
        f.tipo_manutencao,
        f.prioridade,
        f.status
)

SELECT
    inicio_semana_abertura,
    area_planta,
    familia,
    criticidade,
    tipo_manutencao,
    prioridade,
    status,
    qtd_ordens_abertas,
    horas_hh_em_aberto,
    320.0 AS capacidade_semanal_planta_hh,
    ROUND(horas_hh_em_aberto / 320.0, 2) AS backlog_equivalente_semanas
FROM carteira_aberta;
