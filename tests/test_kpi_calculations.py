"""Testes unitários e de contrato para os KPIs de Engenharia e camada Gold (Fase 4)."""

from __future__ import annotations

from pathlib import Path

import pandas as pd
import pytest

from src.gold.export_local_gold import build_local_gold
from src.utils.kpi_calculations import (
    calculate_backlog_weeks,
    calculate_mtbf,
    calculate_mttr,
    calculate_physical_availability,
    calculate_planned_maintenance_pct,
    calculate_preventive_adherence_pct,
)


def test_mtbf_standard_and_zero_failure_cases() -> None:
    """Valida cálculo de MTBF (NBR 5462) em cenário normal e sem falhas."""
    # 720h disponíveis no mês, 20h de parada em 4 falhas -> (720 - 20) / 4 = 175.0h
    assert calculate_mtbf(720.0, 20.0, 4) == 175.0
    # Sem falhas no mês -> retorna horas operadas totais
    assert calculate_mtbf(720.0, 0.0, 0) == 720.0


def test_mttr_standard_and_zero_failure_cases() -> None:
    """Valida cálculo de MTTR em cenário normal e sem falhas."""
    assert calculate_mttr(20.0, 4) == 5.0
    assert calculate_mttr(0.0, 0) == 0.0


def test_physical_availability_consistency_with_mtbf_and_mttr() -> None:
    """Confirma identidade matemática: MTBF / (MTBF + MTTR) == Horas Operadas / Disponíveis."""
    mtbf = calculate_mtbf(1000.0, 40.0, 8)  # (1000 - 40) / 8 = 120.0h
    mttr = calculate_mttr(40.0, 8)  # 40 / 8 = 5.0h
    disponibilidade = calculate_physical_availability(mtbf, mttr)

    assert mtbf == 120.0
    assert mttr == 5.0
    # 120 / (120 + 5) = 96.0% == (1000 - 40) / 1000
    assert disponibilidade == 96.0
    assert calculate_physical_availability(0.0, 0.0) == 0.0


def test_planning_kpis_backlog_planned_ratio_and_adherence() -> None:
    """Valida KPIs do time de Planejamento e Controle de Manutenção (PCM)."""
    assert calculate_planned_maintenance_pct(68, 100) == 68.0
    assert calculate_planned_maintenance_pct(0, 0) == 0.0

    # 960 HH abertas para equipe com capacidade de 320 HH/semana = 3.0 semanas de backlog
    assert calculate_backlog_weeks(960.0, 320.0) == 3.0

    # 86 preventivas no prazo de 100 concluídas = 86.0%
    assert calculate_preventive_adherence_pct(86, 100) == 86.0


def test_kpi_functions_reject_invalid_inputs() -> None:
    """Garante que entradas negativas ou inconsistentes disparam ValueError."""
    with pytest.raises(ValueError):
        calculate_mtbf(-10.0, 5.0, 1)

    with pytest.raises(ValueError):
        calculate_backlog_weeks(100.0, 0.0)

    with pytest.raises(ValueError):
        calculate_planned_maintenance_pct(120, 100)

    with pytest.raises(ValueError):
        calculate_preventive_adherence_pct(50, 40)


def test_gold_star_schema_contract_and_kpis_end_to_end(tmp_path: Path) -> None:
    """Teste de integração: valida limpeza Silver -> Star Schema Gold e KPIs resultantes."""
    raw_dir = tmp_path / "raw"
    gold_dir = tmp_path / "gold"
    counts = build_local_gold(raw_dir=raw_dir, gold_dir=gold_dir)

    assert counts["dim_equipamento"] == 60
    assert counts["dim_calendario"] == 730
    assert counts["silver_quarantine_ordens"] == 32

    fato_om = pd.read_parquet(gold_dir / "fato_ordens_manutencao.parquet")
    dim_eqp = pd.read_parquet(gold_dir / "dim_equipamento.parquet")

    # Integridade referencial Star Schema e ausência de anomalias na Gold
    assert fato_om["id_om"].is_unique
    assert (fato_om["tempo_parada_horas"] >= 0).all()
    assert set(fato_om["sk_equipamento"]).issubset(set(dim_eqp["sk_equipamento"]))

    # Verifica faixa realista de Disponibilidade Física da planta (> 85% e < 99.9%)
    horas_disp_24m = float((dim_eqp["horas_operacao_padrao_dia"] * 730).sum())
    corretivas = fato_om[fato_om["flag_falha_corretiva"] == 1]
    parada_corr = float(corretivas["tempo_parada_horas"].sum())
    qtd_falhas = len(corretivas)

    mtbf = calculate_mtbf(horas_disp_24m, parada_corr, qtd_falhas)
    mttr = calculate_mttr(parada_corr, qtd_falhas)
    disp = calculate_physical_availability(mtbf, mttr)

    assert mtbf > mttr > 0
    assert 85.0 <= disp <= 99.9
