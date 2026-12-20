# Databricks notebook source
"""Camada Bronze — Ingestão Incremental Idempotente via COPY INTO (Unity Catalog).

Utiliza o comando nativo `COPY INTO` do Databricks Delta Lake para ingerir arquivos
brutos (CSV e JSON Lines) a partir de um Volume do Unity Catalog:
- bronze.equipamentos_raw  (padrão: equipamentos*.csv)
- bronze.ordens_raw        (padrão: ordens_manutencao*.csv)
- bronze.custos_raw        (padrão: custos_falhas*.json)

Por que `COPY INTO` em vez de `df.write.mode("append")`?
- O Delta Lake registra no `_delta_log` quais arquivos físicos já foram carregados.
- Reexecutar o Job sobre os mesmos arquivos resulta em **0 linhas duplicadas** na Bronze,
  enquanto novos lotes depositados no Volume (ex.: `ordens_manutencao_2026_12.csv`)
  são ingeridos incrementalmente.

Metadados técnicos obrigatórios de auditoria e linhagem:
- _ingestion_timestamp : Timestamp exato da carga (`CURRENT_TIMESTAMP()`).
- _source_file         : Caminho do arquivo no Unity Catalog (`_metadata.file_path`).
"""

from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from pyspark.sql import SparkSession


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Ingestão idempotente da camada Bronze no Databricks via COPY INTO."
    )
    parser.add_argument(
        "--catalog",
        type=str,
        default="workspace",
        help="Catálogo do Unity Catalog (padrão 'workspace' no Databricks Free Edition).",
    )
    parser.add_argument(
        "--volume-name",
        type=str,
        default="raw_landing",
        help="Nome do Volume no schema bronze onde ficam os arquivos brutos.",
    )
    parser.add_argument(
        "--force-copy",
        action="store_true",
        default=False,
        help="Se ativado, força a reingestão de arquivos já processados (force='true').",
    )
    parser.add_argument(
        "--seed-if-empty",
        action="store_true",
        default=True,
        help="Gera automaticamente os arquivos sintéticos no Volume caso ainda não existam.",
    )
    # parse_known_args evita falhas quando executado interativamente em Notebook Databricks
    args, _ = parser.parse_known_args()
    return args


def prepare_unity_catalog_environment(
    spark: SparkSession, catalog: str, volume_name: str
) -> Path:
    """Garante catálogo ativo, schemas Medallion e Volume de landing no Unity Catalog."""
    spark.sql(f"USE CATALOG `{catalog}`")
    spark.sql("CREATE SCHEMA IF NOT EXISTS bronze")
    spark.sql("CREATE SCHEMA IF NOT EXISTS silver")
    spark.sql("CREATE SCHEMA IF NOT EXISTS gold")
    spark.sql(f"CREATE VOLUME IF NOT EXISTS `{catalog}`.bronze.`{volume_name}`")
    return Path(f"/Volumes/{catalog}/bronze/{volume_name}")


def ensure_landing_files_exist(landing_dir: Path, seed_if_empty: bool = True) -> None:
    """Verifica presença dos arquivos brutos no Volume e gera-os se solicitado."""
    required_files = [
        landing_dir / "equipamentos_raw.csv",
        landing_dir / "ordens_manutencao_raw.csv",
        landing_dir / "custos_falhas_raw.json",
    ]
    missing = [f for f in required_files if not f.exists()]
    if not missing:
        return

    if not seed_if_empty:
        missing_names = ", ".join(f.name for f in missing)
        raise FileNotFoundError(
            f"Arquivos brutos ausentes em {landing_dir}: {missing_names}"
        )

    # Garante que a raiz do bundle esteja no sys.path em execuções Serverless Notebook
    cwd_path = Path(os.getcwd()).resolve()
    for candidate in (cwd_path, *cwd_path.parents):
        if (candidate / "data_generator" / "generate_mock_data.py").exists():
            if str(candidate) not in sys.path:
                sys.path.insert(0, str(candidate))
            break

    from data_generator.generate_mock_data import generate_all

    print(f"[BRONZE] Volume vazio detectado. Gerando carga inicial sintética em {landing_dir}...")
    generate_all(output_dir=landing_dir, seed=42)


def copy_into_delta(
    spark: SparkSession,
    volume_uri: str,
    file_pattern: str,
    file_format: str,
    target_table: str,
    force_copy: bool = False,
) -> dict[str, int]:
    """Cria tabela Delta vazia (se não existir) e executa COPY INTO idempotente."""
    spark.sql(f"CREATE TABLE IF NOT EXISTS {target_table} USING DELTA")

    force_literal = "true" if force_copy else "false"
    if file_format.upper() == "CSV":
        format_opts = (
            "'header' = 'true', 'inferSchema' = 'true', 'mergeSchema' = 'true'"
        )
    else:
        format_opts = "'inferSchema' = 'true', 'mergeSchema' = 'true'"

    copy_sql = f"""
        COPY INTO {target_table}
        FROM (
            SELECT
                *,
                CURRENT_TIMESTAMP() AS _ingestion_timestamp,
                _metadata.file_path AS _source_file
            FROM '{volume_uri}'
        )
        FILEFORMAT = {file_format.upper()}
        PATTERN = '{file_pattern}'
        FORMAT_OPTIONS ({format_opts})
        COPY_OPTIONS (
            'mergeSchema' = 'true',
            'force' = '{force_literal}'
        )
    """
    result_rows = spark.sql(copy_sql).collect()
    inserted_rows = (
        int(result_rows[0]["num_inserted_rows"])
        if result_rows and "num_inserted_rows" in result_rows[0]
        else 0
    )
    total_rows = spark.table(target_table).count()
    print(
        f"[BRONZE] COPY INTO {target_table} (pattern='{file_pattern}'): "
        f"{inserted_rows} novas linhas inseridas | total na tabela = {total_rows}."
    )
    return {"inserted_rows": inserted_rows, "total_rows": total_rows}


def _resolve_widget_or_cli_params(
    spark: SparkSession, cli_args: argparse.Namespace
) -> argparse.Namespace:
    """Integra parâmetros vindos de `base_parameters` (Databricks Widgets) ou CLI."""
    try:
        dbutils = globals().get("dbutils")
        if dbutils is None:
            from pyspark.dbutils import DBUtils

            dbutils = DBUtils(spark)
        for param_name in ("catalog", "volume_name"):
            default_val = getattr(cli_args, param_name)
            try:
                widget_val = dbutils.widgets.get(param_name)
                if widget_val:
                    setattr(cli_args, param_name, widget_val)
            except Exception:
                dbutils.widgets.text(param_name, str(default_val))
    except Exception:
        pass
    return cli_args


def run_bronze_ingestion(
    catalog: str = "workspace",
    volume_name: str = "raw_landing",
    force_copy: bool = False,
    seed_if_empty: bool = True,
    cli_args: argparse.Namespace | None = None,
) -> dict[str, dict[str, int]]:
    """Orquestra a carga incremental idempotente da camada Bronze via COPY INTO."""
    from pyspark.sql import SparkSession

    spark = SparkSession.builder.appName("PCM_01_Ingest_Bronze_CopyInto").getOrCreate()
    if cli_args is not None:
        resolved = _resolve_widget_or_cli_params(spark, cli_args)
        catalog = resolved.catalog
        volume_name = resolved.volume_name
    landing_dir = prepare_unity_catalog_environment(spark, catalog, volume_name)
    ensure_landing_files_exist(landing_dir, seed_if_empty=seed_if_empty)

    base_uri = f"/Volumes/{catalog}/bronze/{volume_name}"
    metrics = {
        "bronze.equipamentos_raw": copy_into_delta(
            spark=spark,
            volume_uri=base_uri,
            file_pattern="equipamentos*.csv",
            file_format="CSV",
            target_table="bronze.equipamentos_raw",
            force_copy=force_copy,
        ),
        "bronze.ordens_raw": copy_into_delta(
            spark=spark,
            volume_uri=base_uri,
            file_pattern="ordens_manutencao*.csv",
            file_format="CSV",
            target_table="bronze.ordens_raw",
            force_copy=force_copy,
        ),
        "bronze.custos_raw": copy_into_delta(
            spark=spark,
            volume_uri=base_uri,
            file_pattern="custos_falhas*.json",
            file_format="JSON",
            target_table="bronze.custos_raw",
            force_copy=force_copy,
        ),
    }
    return metrics


if __name__ == "__main__":
    parsed_args = _parse_args()
    run_bronze_ingestion(
        catalog=parsed_args.catalog,
        volume_name=parsed_args.volume_name,
        force_copy=parsed_args.force_copy,
        seed_if_empty=parsed_args.seed_if_empty,
        cli_args=parsed_args,
    )
