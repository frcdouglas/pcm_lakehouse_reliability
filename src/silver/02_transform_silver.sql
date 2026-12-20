-- =============================================================================
-- Camada Silver: Limpeza, Deduplicacao, Data Quality e Upsert Incremental
-- Estrategia:
--   * CREATE TABLE IF NOT EXISTS ... CLUSTER BY (...) + MERGE INTO
--   * Janela movel incremental de 3 meses (Rolling Lookback Window) com
--     fallback automatico (1900-01-01) na 1a carga historica (Cold Start)
--   * Podagem de arquivos na origem (USING) e no destino (clausula ON)
-- Dialeto: Databricks Spark SQL (Delta Lake / Unity Catalog)
-- =============================================================================

USE CATALOG workspace;
CREATE SCHEMA IF NOT EXISTS silver;

-- -----------------------------------------------------------------------------
-- 1. Cadastro Limpo e Deduplicado de Equipamentos (silver.equipamentos)
-- Dimensao cadastral enxuta: deduplicada pela chave tag_equipamento
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS silver.equipamentos (
    tag_equipamento STRING,
    descricao STRING,
    familia STRING,
    criticidade STRING,
    area_planta STRING,
    fabricante STRING,
    data_instalacao DATE,
    horas_operacao_padrao_dia DOUBLE,
    _ingestion_timestamp TIMESTAMP,
    _source_file STRING
)
USING DELTA;

MERGE INTO silver.equipamentos AS tgt
USING (
    WITH raw_dedup AS (
        SELECT
            UPPER(TRIM(CAST(tag_equipamento AS STRING))) AS tag_equipamento,
            TRIM(CAST(descricao AS STRING)) AS descricao,
            INITCAP(TRIM(CAST(familia AS STRING))) AS familia,
            UPPER(TRIM(CAST(criticidade AS STRING))) AS criticidade,
            TRIM(CAST(area_planta AS STRING)) AS area_planta,
            TRIM(CAST(fabricante AS STRING)) AS fabricante,
            CAST(data_instalacao AS DATE) AS data_instalacao,
            COALESCE(CAST(horas_operacao_padrao_dia AS DOUBLE), 24.0) AS horas_operacao_padrao_dia,
            _ingestion_timestamp,
            _source_file
        FROM bronze.equipamentos_raw
        WHERE
            tag_equipamento IS NOT NULL
            AND TRIM(CAST(tag_equipamento AS STRING)) <> ''
        QUALIFY ROW_NUMBER() OVER (
            PARTITION BY UPPER(TRIM(CAST(tag_equipamento AS STRING)))
            ORDER BY _ingestion_timestamp DESC
        ) = 1
    )

    SELECT
        tag_equipamento,
        descricao,
        familia,
        criticidade,
        area_planta,
        fabricante,
        data_instalacao,
        horas_operacao_padrao_dia,
        _ingestion_timestamp,
        _source_file
    FROM raw_dedup
    WHERE
        criticidade IN ('A', 'B', 'C')
        AND horas_operacao_padrao_dia > 0
) AS src
    ON tgt.tag_equipamento = src.tag_equipamento
WHEN MATCHED THEN
    UPDATE SET
        tgt.descricao = src.descricao,
        tgt.familia = src.familia,
        tgt.criticidade = src.criticidade,
        tgt.area_planta = src.area_planta,
        tgt.fabricante = src.fabricante,
        tgt.data_instalacao = src.data_instalacao,
        tgt.horas_operacao_padrao_dia = src.horas_operacao_padrao_dia,
        tgt._ingestion_timestamp = src._ingestion_timestamp,
        tgt._source_file = src._source_file
WHEN NOT MATCHED THEN
    INSERT (
        tag_equipamento,
        descricao,
        familia,
        criticidade,
        area_planta,
        fabricante,
        data_instalacao,
        horas_operacao_padrao_dia,
        _ingestion_timestamp,
        _source_file
    )
    VALUES (
        src.tag_equipamento,
        src.descricao,
        src.familia,
        src.criticidade,
        src.area_planta,
        src.fabricante,
        src.data_instalacao,
        src.horas_operacao_padrao_dia,
        src._ingestion_timestamp,
        src._source_file
    );

-- -----------------------------------------------------------------------------
-- 2. Tabela de Quarentena de Ordens (Auditoria de Rejeicoes de Data Quality)
-- Escopo limitado aos ultimos 3 meses apos a carga inicial
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS silver.quarantine_ordens (
    id_om STRING,
    tag_equipamento STRING,
    tipo_manutencao STRING,
    data_abertura TIMESTAMP,
    data_encerramento TIMESTAMP,
    tempo_parada_horas DOUBLE,
    status STRING,
    motivo_rejeicao STRING,
    _quarantine_timestamp TIMESTAMP,
    _source_file STRING
)
USING DELTA;

-- Garantimos a criacao previa de silver.ordens_manutencao (com Liquid Clustering
-- por data_abertura) para calcular a janela movel incremental de 3 meses
CREATE TABLE IF NOT EXISTS silver.ordens_manutencao (
    id_om STRING,
    tag_equipamento STRING,
    tipo_manutencao STRING,
    classe_manutencao STRING,
    prioridade STRING,
    data_abertura TIMESTAMP,
    data_programada DATE,
    data_inicio TIMESTAMP,
    data_encerramento TIMESTAMP,
    tempo_parada_horas DOUBLE,
    duracao_intervencao_horas DOUBLE,
    horas_estimadas_hh DOUBLE,
    status STRING,
    flag_concluida_no_prazo BOOLEAN,
    _ingestion_timestamp TIMESTAMP,
    _source_file STRING
)
USING DELTA
CLUSTER BY (data_abertura);

MERGE INTO silver.quarantine_ordens AS tgt
USING (
    WITH janela_incremental AS (
        SELECT
            COALESCE(
                CAST(ADD_MONTHS(CAST(MAX(data_abertura) AS DATE), -3) AS TIMESTAMP),
                TIMESTAMP '1900-01-01 00:00:00'
            ) AS dt_corte
        FROM silver.ordens_manutencao
    ),

    ordens_tipadas AS (
        SELECT
            UPPER(TRIM(CAST(r.id_om AS STRING))) AS id_om,
            UPPER(TRIM(CAST(r.tag_equipamento AS STRING))) AS tag_equipamento,
            INITCAP(TRIM(CAST(r.tipo_manutencao AS STRING))) AS tipo_manutencao,
            TRIM(CAST(r.prioridade AS STRING)) AS prioridade,
            CAST(r.data_abertura AS TIMESTAMP) AS data_abertura,
            CAST(r.data_programada AS DATE) AS data_programada,
            CAST(r.data_inicio AS TIMESTAMP) AS data_inicio,
            CAST(r.data_encerramento AS TIMESTAMP) AS data_encerramento,
            COALESCE(CAST(r.tempo_parada_horas AS DOUBLE), 0.0) AS tempo_parada_horas,
            COALESCE(CAST(r.horas_estimadas_hh AS DOUBLE), 0.0) AS horas_estimadas_hh,
            TRIM(CAST(r.status AS STRING)) AS status,
            r._ingestion_timestamp,
            r._source_file
        FROM bronze.ordens_raw AS r
        CROSS JOIN janela_incremental AS j
        WHERE
            r.id_om IS NOT NULL
            AND (
                CAST(r.data_abertura AS TIMESTAMP) IS NULL
                OR CAST(r.data_abertura AS TIMESTAMP) >= j.dt_corte
            )
        QUALIFY ROW_NUMBER() OVER (
            PARTITION BY UPPER(TRIM(CAST(r.id_om AS STRING)))
            ORDER BY r._ingestion_timestamp DESC
        ) = 1
    )

    SELECT
        o.id_om,
        o.tag_equipamento,
        o.tipo_manutencao,
        o.data_abertura,
        o.data_encerramento,
        o.tempo_parada_horas,
        o.status,
        CASE
            WHEN o.data_abertura IS NULL THEN 'DATA_ABERTURA_NULA'
            WHEN o.data_encerramento IS NOT NULL AND o.data_encerramento < o.data_abertura
                THEN 'DATA_ENCERRAMENTO_ANTERIOR_ABERTURA'
            WHEN o.tempo_parada_horas < 0 THEN 'TEMPO_PARADA_NEGATIVO'
            WHEN e.tag_equipamento IS NULL THEN 'TAG_EQUIPAMENTO_INEXISTENTE'
        END AS motivo_rejeicao,
        CURRENT_TIMESTAMP() AS _quarantine_timestamp,
        o._source_file
    FROM ordens_tipadas AS o
    LEFT JOIN silver.equipamentos AS e
        ON o.tag_equipamento = e.tag_equipamento
    WHERE
        o.data_abertura IS NULL
        OR (o.data_encerramento IS NOT NULL AND o.data_encerramento < o.data_abertura)
        OR o.tempo_parada_horas < 0
        OR e.tag_equipamento IS NULL
) AS src
    ON tgt.id_om = src.id_om
WHEN MATCHED THEN
    UPDATE SET
        tgt.tag_equipamento = src.tag_equipamento,
        tgt.tipo_manutencao = src.tipo_manutencao,
        tgt.data_abertura = src.data_abertura,
        tgt.data_encerramento = src.data_encerramento,
        tgt.tempo_parada_horas = src.tempo_parada_horas,
        tgt.status = src.status,
        tgt.motivo_rejeicao = src.motivo_rejeicao,
        tgt._quarantine_timestamp = src._quarantine_timestamp,
        tgt._source_file = src._source_file
WHEN NOT MATCHED THEN
    INSERT (
        id_om,
        tag_equipamento,
        tipo_manutencao,
        data_abertura,
        data_encerramento,
        tempo_parada_horas,
        status,
        motivo_rejeicao,
        _quarantine_timestamp,
        _source_file
    )
    VALUES (
        src.id_om,
        src.tag_equipamento,
        src.tipo_manutencao,
        src.data_abertura,
        src.data_encerramento,
        src.tempo_parada_horas,
        src.status,
        src.motivo_rejeicao,
        src._quarantine_timestamp,
        src._source_file
    );

-- -----------------------------------------------------------------------------
-- 3. Ordens de Manutencao Validadas e Enriquecidas (silver.ordens_manutencao)
-- Janela movel de 3 meses: filtra origem (USING) e poda arquivos no destino (ON)
-- -----------------------------------------------------------------------------
MERGE INTO silver.ordens_manutencao AS tgt
USING (
    WITH janela_incremental AS (
        SELECT
            COALESCE(
                CAST(ADD_MONTHS(CAST(MAX(data_abertura) AS DATE), -3) AS TIMESTAMP),
                TIMESTAMP '1900-01-01 00:00:00'
            ) AS dt_corte
        FROM silver.ordens_manutencao
    ),

    ordens_dedup AS (
        SELECT
            UPPER(TRIM(CAST(r.id_om AS STRING))) AS id_om,
            UPPER(TRIM(CAST(r.tag_equipamento AS STRING))) AS tag_equipamento,
            INITCAP(TRIM(CAST(r.tipo_manutencao AS STRING))) AS tipo_manutencao,
            TRIM(CAST(r.prioridade AS STRING)) AS prioridade,
            CAST(r.data_abertura AS TIMESTAMP) AS data_abertura,
            CAST(r.data_programada AS DATE) AS data_programada,
            CAST(r.data_inicio AS TIMESTAMP) AS data_inicio,
            CAST(r.data_encerramento AS TIMESTAMP) AS data_encerramento,
            COALESCE(CAST(r.tempo_parada_horas AS DOUBLE), 0.0) AS tempo_parada_horas,
            COALESCE(CAST(r.horas_estimadas_hh AS DOUBLE), 0.0) AS horas_estimadas_hh,
            TRIM(CAST(r.status AS STRING)) AS status,
            r._ingestion_timestamp,
            r._source_file,
            j.dt_corte
        FROM bronze.ordens_raw AS r
        CROSS JOIN janela_incremental AS j
        WHERE
            r.id_om IS NOT NULL
            AND CAST(r.data_abertura AS TIMESTAMP) >= j.dt_corte
        QUALIFY ROW_NUMBER() OVER (
            PARTITION BY UPPER(TRIM(CAST(r.id_om AS STRING)))
            ORDER BY r._ingestion_timestamp DESC
        ) = 1
    )

    SELECT
        o.id_om,
        o.tag_equipamento,
        o.tipo_manutencao,
        CASE
            WHEN o.tipo_manutencao IN ('Preventiva', 'Preditiva') THEN 'Planejada'
            ELSE 'Não Planejada'
        END AS classe_manutencao,
        o.prioridade,
        o.data_abertura,
        COALESCE(o.data_programada, CAST(o.data_abertura AS DATE)) AS data_programada,
        o.data_inicio,
        o.data_encerramento,
        o.tempo_parada_horas,
        CASE
            WHEN
                o.data_inicio IS NOT NULL
                AND o.data_encerramento IS NOT NULL
                AND o.data_encerramento >= o.data_inicio
                THEN ROUND(
                    (UNIX_TIMESTAMP(o.data_encerramento) - UNIX_TIMESTAMP(o.data_inicio)) / 3600.0,
                    2
                )
            ELSE 0.0
        END AS duracao_intervencao_horas,
        o.horas_estimadas_hh,
        o.status,
        COALESCE(
            o.status = 'Concluída'
            AND o.data_encerramento IS NOT NULL
            AND CAST(o.data_encerramento AS DATE)
            <= COALESCE(o.data_programada, CAST(o.data_abertura AS DATE)),
            FALSE
        ) AS flag_concluida_no_prazo,
        o._ingestion_timestamp,
        o._source_file,
        o.dt_corte
    FROM ordens_dedup AS o
    INNER JOIN silver.equipamentos AS e
        ON o.tag_equipamento = e.tag_equipamento
    WHERE
        o.data_abertura IS NOT NULL
        AND (o.data_encerramento IS NULL OR o.data_encerramento >= o.data_abertura)
        AND o.tempo_parada_horas >= 0
) AS src
    ON
        tgt.id_om = src.id_om
        AND tgt.data_abertura >= src.dt_corte
WHEN MATCHED THEN
    UPDATE SET
        tgt.tag_equipamento = src.tag_equipamento,
        tgt.tipo_manutencao = src.tipo_manutencao,
        tgt.classe_manutencao = src.classe_manutencao,
        tgt.prioridade = src.prioridade,
        tgt.data_abertura = src.data_abertura,
        tgt.data_programada = src.data_programada,
        tgt.data_inicio = src.data_inicio,
        tgt.data_encerramento = src.data_encerramento,
        tgt.tempo_parada_horas = src.tempo_parada_horas,
        tgt.duracao_intervencao_horas = src.duracao_intervencao_horas,
        tgt.horas_estimadas_hh = src.horas_estimadas_hh,
        tgt.status = src.status,
        tgt.flag_concluida_no_prazo = src.flag_concluida_no_prazo,
        tgt._ingestion_timestamp = src._ingestion_timestamp,
        tgt._source_file = src._source_file
WHEN NOT MATCHED THEN
    INSERT (
        id_om,
        tag_equipamento,
        tipo_manutencao,
        classe_manutencao,
        prioridade,
        data_abertura,
        data_programada,
        data_inicio,
        data_encerramento,
        tempo_parada_horas,
        duracao_intervencao_horas,
        horas_estimadas_hh,
        status,
        flag_concluida_no_prazo,
        _ingestion_timestamp,
        _source_file
    )
    VALUES (
        src.id_om,
        src.tag_equipamento,
        src.tipo_manutencao,
        src.classe_manutencao,
        src.prioridade,
        src.data_abertura,
        src.data_programada,
        src.data_inicio,
        src.data_encerramento,
        src.tempo_parada_horas,
        src.duracao_intervencao_horas,
        src.horas_estimadas_hh,
        src.status,
        src.flag_concluida_no_prazo,
        src._ingestion_timestamp,
        src._source_file
    );

-- -----------------------------------------------------------------------------
-- 4. Apontamentos de Custos e Modos de Falha FMEA (silver.custos_falhas)
-- Limitado aos apontamentos das OMs da janela movel de 3 meses
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS silver.custos_falhas (
    id_apontamento STRING,
    id_om STRING,
    centro_custo STRING,
    custo_mao_de_obra DECIMAL(14, 2),
    custo_materiais_pecas DECIMAL(14, 2),
    custo_total DECIMAL(14, 2),
    codigo_modo_falha STRING,
    descricao_modo_falha STRING,
    categoria_falha STRING,
    _ingestion_timestamp TIMESTAMP,
    _source_file STRING
)
USING DELTA;

MERGE INTO silver.custos_falhas AS tgt
USING (
    WITH estado_custos AS (
        SELECT MAX(id_apontamento) AS ultimo_apontamento
        FROM silver.custos_falhas
    ),

    limite_ordens AS (
        SELECT
            COALESCE(
                CAST(ADD_MONTHS(CAST(MAX(data_abertura) AS DATE), -3) AS TIMESTAMP),
                TIMESTAMP '1900-01-01 00:00:00'
            ) AS dt_3m
        FROM silver.ordens_manutencao
    ),

    janela_custos AS (
        SELECT
            CASE
                WHEN ec.ultimo_apontamento IS NULL THEN TIMESTAMP '1900-01-01 00:00:00'
                ELSE lo.dt_3m
            END AS dt_corte
        FROM estado_custos AS ec
        CROSS JOIN limite_ordens AS lo
    ),

    ordens_janela AS (
        SELECT o.id_om
        FROM silver.ordens_manutencao AS o
        CROSS JOIN janela_custos AS j
        WHERE o.data_abertura >= j.dt_corte
    ),

    custos_dedup AS (
        SELECT
            UPPER(TRIM(CAST(r.id_apontamento AS STRING))) AS id_apontamento,
            UPPER(TRIM(CAST(r.id_om AS STRING))) AS id_om,
            UPPER(TRIM(COALESCE(CAST(r.centro_custo AS STRING), 'CC-NAO-INFORMADO')))
                AS centro_custo,
            COALESCE(CAST(r.custo_mao_de_obra AS DECIMAL(14, 2)), CAST(0.00 AS DECIMAL(14, 2)))
                AS custo_mao_de_obra,
            COALESCE(CAST(r.custo_materiais_pecas AS DECIMAL(14, 2)), CAST(0.00 AS DECIMAL(14, 2)))
                AS custo_materiais_pecas,
            UPPER(TRIM(COALESCE(CAST(r.codigo_modo_falha AS STRING), 'MAN-00')))
                AS codigo_modo_falha,
            TRIM(
                COALESCE(
                    CAST(r.descricao_modo_falha AS STRING),
                    'Manutenção Programada / Sem Falha'
                )
            ) AS descricao_modo_falha,
            r._ingestion_timestamp,
            r._source_file
        FROM bronze.custos_raw AS r
        INNER JOIN ordens_janela AS oj
            ON UPPER(TRIM(CAST(r.id_om AS STRING))) = oj.id_om
        WHERE r.id_apontamento IS NOT NULL
        QUALIFY ROW_NUMBER() OVER (
            PARTITION BY UPPER(TRIM(CAST(r.id_apontamento AS STRING)))
            ORDER BY r._ingestion_timestamp DESC
        ) = 1
    )

    SELECT
        c.id_apontamento,
        c.id_om,
        c.centro_custo,
        c.custo_mao_de_obra,
        c.custo_materiais_pecas,
        CAST(c.custo_mao_de_obra + c.custo_materiais_pecas AS DECIMAL(14, 2)) AS custo_total,
        c.codigo_modo_falha,
        c.descricao_modo_falha,
        CASE
            WHEN c.codigo_modo_falha = 'FAL-01' THEN 'Mecânica - Vedação'
            WHEN c.codigo_modo_falha IN ('FAL-02', 'FAL-04', 'FAL-05')
                THEN 'Mecânica - Rotativos e Transmissão'
            WHEN c.codigo_modo_falha = 'FAL-03' THEN 'Elétrica e Acionamento'
            WHEN c.codigo_modo_falha = 'FAL-06' THEN 'Hidráulica e Processo'
            WHEN c.codigo_modo_falha IN ('FAL-07', 'FAL-08') THEN 'Instrumentação e Pneumática'
            ELSE 'Manutenção Programada (Sem Falha)'
        END AS categoria_falha,
        c._ingestion_timestamp,
        c._source_file
    FROM custos_dedup AS c
) AS src
    ON tgt.id_apontamento = src.id_apontamento
WHEN MATCHED THEN
    UPDATE SET
        tgt.id_om = src.id_om,
        tgt.centro_custo = src.centro_custo,
        tgt.custo_mao_de_obra = src.custo_mao_de_obra,
        tgt.custo_materiais_pecas = src.custo_materiais_pecas,
        tgt.custo_total = src.custo_total,
        tgt.codigo_modo_falha = src.codigo_modo_falha,
        tgt.descricao_modo_falha = src.descricao_modo_falha,
        tgt.categoria_falha = src.categoria_falha,
        tgt._ingestion_timestamp = src._ingestion_timestamp,
        tgt._source_file = src._source_file
WHEN NOT MATCHED THEN
    INSERT (
        id_apontamento,
        id_om,
        centro_custo,
        custo_mao_de_obra,
        custo_materiais_pecas,
        custo_total,
        codigo_modo_falha,
        descricao_modo_falha,
        categoria_falha,
        _ingestion_timestamp,
        _source_file
    )
    VALUES (
        src.id_apontamento,
        src.id_om,
        src.centro_custo,
        src.custo_mao_de_obra,
        src.custo_materiais_pecas,
        src.custo_total,
        src.codigo_modo_falha,
        src.descricao_modo_falha,
        src.categoria_falha,
        src._ingestion_timestamp,
        src._source_file
    );
