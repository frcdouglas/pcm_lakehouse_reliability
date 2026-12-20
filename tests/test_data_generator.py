"""Testes automatizados para validação do gerador de dados sintéticos (Fase 2)."""

from __future__ import annotations

import json
from pathlib import Path

from data_generator.generate_mock_data import BAD_ACTOR_PUMPS, generate_all


def test_generator_creates_files_and_expected_schemas(tmp_path: Path) -> None:
    """Garante que os 3 arquivos brutos (CSV/JSONL) são gerados com os schemas esperados."""
    datasets = generate_all(output_dir=tmp_path, seed=42)

    eqp_file = tmp_path / "equipamentos_raw.csv"
    om_file = tmp_path / "ordens_manutencao_raw.csv"
    custos_file = tmp_path / "custos_falhas_raw.json"

    assert eqp_file.exists()
    assert om_file.exists()
    assert custos_file.exists()

    expected_eqp_cols = {
        "tag_equipamento",
        "descricao",
        "familia",
        "criticidade",
        "area_planta",
        "fabricante",
        "data_instalacao",
        "horas_operacao_padrao_dia",
    }
    assert expected_eqp_cols.issubset(set(datasets.equipamentos_df.columns))

    expected_om_cols = {
        "id_om",
        "tag_equipamento",
        "tipo_manutencao",
        "prioridade",
        "data_abertura",
        "data_programada",
        "data_inicio",
        "data_encerramento",
        "tempo_parada_horas",
        "horas_estimadas_hh",
        "status",
    }
    assert expected_om_cols.issubset(set(datasets.ordens_df.columns))

    # Verifica formato JSON Lines válido
    lines = custos_file.read_text(encoding="utf-8").strip().splitlines()
    assert len(lines) == len(datasets.custos_records)
    first_obj = json.loads(lines[0])
    assert {"id_apontamento", "id_om", "centro_custo", "codigo_modo_falha"}.issubset(
        first_obj.keys()
    )


def test_controlled_dirty_data_is_present_for_silver_layer() -> None:
    """Confirma que anomalias controladas foram injetadas para teste da camada Silver."""
    datasets = generate_all(output_dir=None, seed=42)
    om = datasets.ordens_df

    # 1. Duplicatas de ID de OM
    assert om["id_om"].duplicated().sum() >= 40

    # 2. Paradas negativas
    assert (om["tempo_parada_horas"] < 0).sum() == 10

    # 3. Datas invertidas (encerramento < abertura)
    closed = om.dropna(subset=["data_encerramento"])
    assert (closed["data_encerramento"] < closed["data_abertura"]).sum() == 12

    # 4. Tags com espaços ou letras minúsculas para testar UPPER(TRIM())
    assert (om["tag_equipamento"] != om["tag_equipamento"].str.strip().str.upper()).sum() >= 25


def test_business_insights_pareto_and_bad_actor_pumps() -> None:
    """Valida a reprodutibilidade do insight de negócio (Pareto e 3 bombas críticas)."""
    datasets = generate_all(output_dir=None, seed=42)
    om = datasets.ordens_df.copy()
    om["tag_clean"] = om["tag_equipamento"].str.strip().str.upper()

    valid_tags = set(datasets.equipamentos_df["tag_equipamento"].str.strip().str.upper())
    assert len(valid_tags) == 60

    clean_om = om.drop_duplicates(subset=["id_om"])
    clean_om = clean_om[
        (clean_om["tempo_parada_horas"] >= 0)
        & (clean_om["tag_clean"].isin(valid_tags))
        & (~clean_om["id_om"].str.startswith("OM-ERR-"))
    ]

    q4_corr = clean_om[
        (clean_om["tipo_manutencao"] == "Corretiva")
        & (clean_om["data_abertura"] >= "2026-10-01")
    ]
    share_bad_actors = (
        q4_corr[q4_corr["tag_clean"].isin(BAD_ACTOR_PUMPS)]["tempo_parada_horas"].sum()
        / q4_corr["tempo_parada_horas"].sum()
    )
    assert 0.38 <= share_bad_actors <= 0.46
