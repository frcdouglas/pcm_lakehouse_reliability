"""Materializador local das tabelas Gold em Parquet (Contingência Offline para Power BI).

Espelha fielmente as regras das camadas Silver (`02_transform_silver.sql`) e
Gold (`03_model_gold.sql`) utilizando Pandas + PyArrow, gerando em `data/gold_parquet/`:
- dim_equipamento.parquet
- dim_calendario.parquet
- fato_ordens_manutencao.parquet
- fato_custos_manutencao.parquet
- vw_backlog_semanal.parquet
- silver_quarantine_ordens.parquet (para auditoria de Data Quality)

Permite desenvolver e atualizar o modelo semântico `.pbip` no Power BI Desktop mesmo
quando o cluster/SQL Warehouse da Databricks Free Edition estiver desligado.
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path

import pandas as pd

from data_generator.generate_mock_data import generate_all

MESES_PT = {
    1: ("Janeiro", "Jan"),
    2: ("Fevereiro", "Fev"),
    3: ("Março", "Mar"),
    4: ("Abril", "Abr"),
    5: ("Maio", "Mai"),
    6: ("Junho", "Jun"),
    7: ("Julho", "Jul"),
    8: ("Agosto", "Ago"),
    9: ("Setembro", "Set"),
    10: ("Outubro", "Out"),
    11: ("Novembro", "Nov"),
    12: ("Dezembro", "Dez"),
}


def _categorize_fmea(code: str) -> str:
    if code == "FAL-01":
        return "Mecânica - Vedação"
    if code in {"FAL-02", "FAL-04", "FAL-05"}:
        return "Mecânica - Rotativos e Transmissão"
    if code == "FAL-03":
        return "Elétrica e Acionamento"
    if code == "FAL-06":
        return "Hidráulica e Processo"
    if code in {"FAL-07", "FAL-08"}:
        return "Instrumentação e Pneumática"
    return "Manutenção Programada (Sem Falha)"


def build_local_gold(raw_dir: Path, gold_dir: Path) -> dict[str, int]:
    """Executa o pipeline Silver -> Gold localmente e grava arquivos Parquet."""
    if not (raw_dir / "equipamentos_raw.csv").exists():
        generate_all(output_dir=raw_dir, seed=42)

    gold_dir.mkdir(parents=True, exist_ok=True)

    # 1. Silver -> Gold: dim_equipamento
    eqp_raw = pd.read_csv(raw_dir / "equipamentos_raw.csv")
    eqp_raw["tag_equipamento"] = eqp_raw["tag_equipamento"].astype(str).str.strip().str.upper()
    eqp_raw["descricao"] = eqp_raw["descricao"].astype(str).str.strip()
    eqp_raw["familia"] = eqp_raw["familia"].astype(str).str.strip().str.title()
    eqp_raw["criticidade"] = eqp_raw["criticidade"].astype(str).str.strip().str.upper()
    eqp_raw["area_planta"] = eqp_raw["area_planta"].astype(str).str.strip()
    eqp_raw["fabricante"] = eqp_raw["fabricante"].astype(str).str.strip()
    eqp_raw["data_instalacao"] = pd.to_datetime(eqp_raw["data_instalacao"]).dt.date
    eqp_raw["horas_operacao_padrao_dia"] = (
        pd.to_numeric(eqp_raw["horas_operacao_padrao_dia"], errors="coerce").fillna(24.0)
    )

    silver_eqp = (
        eqp_raw[
            eqp_raw["criticidade"].isin(["A", "B", "C"])
            & (eqp_raw["horas_operacao_padrao_dia"] > 0)
        ]
        .drop_duplicates(subset=["tag_equipamento"], keep="last")
        .sort_values("tag_equipamento")
        .reset_index(drop=True)
    )

    dim_equipamento = silver_eqp.copy()
    dim_equipamento.insert(0, "sk_equipamento", range(1, len(dim_equipamento) + 1))
    dim_equipamento.insert(
        5,
        "ordem_criticidade",
        dim_equipamento["criticidade"].map({"A": 1, "B": 2, "C": 3}),
    )

    # 2. Gold: dim_calendario (2025-01-01 a 2026-12-31)
    dates = pd.date_range("2025-01-01", "2026-12-31", freq="D")
    dim_calendario = pd.DataFrame({"dt": dates})
    dim_calendario["sk_data"] = dim_calendario["dt"].dt.strftime("%Y%m%d").astype(int)
    dim_calendario["data"] = dim_calendario["dt"].dt.date
    dim_calendario["ano"] = dim_calendario["dt"].dt.year
    dim_calendario["trimestre_num"] = dim_calendario["dt"].dt.quarter
    dim_calendario["trimestre"] = "T" + dim_calendario["trimestre_num"].astype(str)
    dim_calendario["ano_trimestre"] = (
        dim_calendario["ano"].astype(str) + "-" + dim_calendario["trimestre"]
    )
    dim_calendario["mes"] = dim_calendario["dt"].dt.month
    dim_calendario["nome_mes"] = dim_calendario["mes"].map(lambda m: MESES_PT[m][0])
    dim_calendario["nome_mes_abrev"] = dim_calendario["mes"].map(lambda m: MESES_PT[m][1])
    dim_calendario["ano_mes"] = dim_calendario["dt"].dt.strftime("%Y-%m")
    dim_calendario["ano_mes_num"] = dim_calendario["ano"] * 100 + dim_calendario["mes"]
    dim_calendario["semana_iso"] = dim_calendario["dt"].dt.isocalendar().week.astype(int)
    dim_calendario["inicio_semana"] = (
        dim_calendario["dt"] - pd.to_timedelta(dim_calendario["dt"].dt.day_of_week, unit="D")
    ).dt.date
    # Padrao Spark DAYOFWEEK (1=Domingo .. 7=Sabado)
    dim_calendario["dia_semana_num"] = ((dim_calendario["dt"].dt.day_of_week + 1) % 7) + 1
    dim_calendario["flag_dia_util"] = ~dim_calendario["dia_semana_num"].isin([1, 7])
    dim_calendario = dim_calendario.drop(columns=["dt"])

    # 3. Silver: ordens_manutencao e quarantine_ordens
    om_raw = pd.read_csv(raw_dir / "ordens_manutencao_raw.csv")
    om_raw["id_om"] = om_raw["id_om"].astype(str).str.strip().str.upper()
    om_raw["tag_equipamento"] = om_raw["tag_equipamento"].astype(str).str.strip().str.upper()
    om_raw["tipo_manutencao"] = om_raw["tipo_manutencao"].astype(str).str.strip().str.title()
    om_raw["prioridade"] = om_raw["prioridade"].astype(str).str.strip()
    om_raw["status"] = om_raw["status"].astype(str).str.strip()
    om_raw["data_abertura"] = pd.to_datetime(om_raw["data_abertura"], errors="coerce")
    om_raw["data_programada"] = pd.to_datetime(om_raw["data_programada"], errors="coerce").dt.date
    om_raw["data_inicio"] = pd.to_datetime(om_raw["data_inicio"], errors="coerce")
    om_raw["data_encerramento"] = pd.to_datetime(om_raw["data_encerramento"], errors="coerce")
    om_raw["tempo_parada_horas"] = pd.to_numeric(
        om_raw["tempo_parada_horas"], errors="coerce"
    ).fillna(0.0)
    om_raw["horas_estimadas_hh"] = pd.to_numeric(
        om_raw["horas_estimadas_hh"], errors="coerce"
    ).fillna(0.0)

    om_dedup = om_raw.drop_duplicates(subset=["id_om"], keep="last").copy()
    valid_tags = set(dim_equipamento["tag_equipamento"])

    cond_abertura_nula = om_dedup["data_abertura"].isna()
    cond_data_inv = om_dedup["data_encerramento"].notna() & (
        om_dedup["data_encerramento"] < om_dedup["data_abertura"]
    )
    cond_parada_neg = om_dedup["tempo_parada_horas"] < 0
    cond_tag_orfa = ~om_dedup["tag_equipamento"].isin(valid_tags)
    any_invalid = cond_abertura_nula | cond_data_inv | cond_parada_neg | cond_tag_orfa

    quarantine_df = om_dedup[any_invalid].copy()
    quarantine_df["motivo_rejeicao"] = "OUTRO"
    quarantine_df.loc[cond_tag_orfa, "motivo_rejeicao"] = "TAG_EQUIPAMENTO_INEXISTENTE"
    quarantine_df.loc[cond_parada_neg, "motivo_rejeicao"] = "TEMPO_PARADA_NEGATIVO"
    quarantine_df.loc[cond_data_inv, "motivo_rejeicao"] = "DATA_ENCERRAMENTO_ANTERIOR_ABERTURA"
    quarantine_df.loc[cond_abertura_nula, "motivo_rejeicao"] = "DATA_ABERTURA_NULA"

    silver_om = om_dedup[~any_invalid].copy()
    silver_om["classe_manutencao"] = silver_om["tipo_manutencao"].apply(
        lambda t: "Planejada" if t in {"Preventiva", "Preditiva"} else "Não Planejada"
    )
    silver_om["data_programada"] = silver_om["data_programada"].fillna(
        silver_om["data_abertura"].dt.date
    )
    dur_mask = (
        silver_om["data_inicio"].notna()
        & silver_om["data_encerramento"].notna()
        & (silver_om["data_encerramento"] >= silver_om["data_inicio"])
    )
    silver_om["duracao_intervencao_horas"] = 0.0
    silver_om.loc[dur_mask, "duracao_intervencao_horas"] = (
        (
            silver_om.loc[dur_mask, "data_encerramento"]
            - silver_om.loc[dur_mask, "data_inicio"]
        ).dt.total_seconds()
        / 3600.0
    ).round(2)

    silver_om["flag_concluida_no_prazo"] = (
        (silver_om["status"] == "Concluída")
        & silver_om["data_encerramento"].notna()
        & (silver_om["data_encerramento"].dt.date <= silver_om["data_programada"])
    )

    # 4. Silver: custos_falhas
    custos_rows = [
        json.loads(line)
        for line in (raw_dir / "custos_falhas_raw.json")
        .read_text(encoding="utf-8")
        .strip()
        .splitlines()
    ]
    custos_raw = pd.DataFrame(custos_rows)
    custos_raw["id_apontamento"] = custos_raw["id_apontamento"].astype(str).str.strip().str.upper()
    custos_raw["id_om"] = custos_raw["id_om"].astype(str).str.strip().str.upper()
    custos_raw["centro_custo"] = (
        custos_raw["centro_custo"].fillna("CC-NAO-INFORMADO").astype(str).str.strip().str.upper()
    )
    custos_raw["custo_mao_de_obra"] = (
        pd.to_numeric(custos_raw["custo_mao_de_obra"], errors="coerce").fillna(0.0).round(2)
    )
    custos_raw["custo_materiais_pecas"] = (
        pd.to_numeric(custos_raw["custo_materiais_pecas"], errors="coerce").fillna(0.0).round(2)
    )
    custos_raw["custo_total"] = (
        custos_raw["custo_mao_de_obra"] + custos_raw["custo_materiais_pecas"]
    ).round(2)
    custos_raw["codigo_modo_falha"] = (
        custos_raw["codigo_modo_falha"].fillna("MAN-00").astype(str).str.strip().str.upper()
    )
    custos_raw["descricao_modo_falha"] = (
        custos_raw["descricao_modo_falha"]
        .fillna("Manutenção Programada / Sem Falha")
        .astype(str)
        .str.strip()
    )
    custos_raw["categoria_falha"] = custos_raw["codigo_modo_falha"].map(_categorize_fmea)

    silver_custos = custos_raw.drop_duplicates(subset=["id_apontamento"], keep="last")
    silver_custos = silver_custos[silver_custos["id_om"].isin(set(silver_om["id_om"]))].copy()

    # 5. Gold: fato_ordens_manutencao e fato_custos_manutencao
    custos_agg = (
        silver_custos.groupby("id_om", as_index=False)
        .agg(
            centro_custo=("centro_custo", "max"),
            custo_mao_de_obra=("custo_mao_de_obra", "sum"),
            custo_materiais_pecas=("custo_materiais_pecas", "sum"),
            custo_total=("custo_total", "sum"),
            codigo_modo_falha=("codigo_modo_falha", "max"),
            descricao_modo_falha=("descricao_modo_falha", "max"),
            categoria_falha=("categoria_falha", "max"),
        )
    )

    fato_om = silver_om.merge(
        dim_equipamento[["sk_equipamento", "tag_equipamento"]],
        on="tag_equipamento",
        how="inner",
    ).merge(custos_agg, on="id_om", how="left")

    fato_om["sk_data_abertura"] = fato_om["data_abertura"].dt.strftime("%Y%m%d").astype(int)
    fato_om["data_abertura_date"] = fato_om["data_abertura"].dt.date
    fato_om["flag_falha_corretiva"] = (
        (fato_om["tipo_manutencao"] == "Corretiva") & (fato_om["status"] == "Concluída")
    ).astype(int)
    fato_om["centro_custo"] = fato_om["centro_custo"].fillna("CC-PENDENTE")
    fato_om["custo_mao_de_obra"] = fato_om["custo_mao_de_obra"].fillna(0.0).round(2)
    fato_om["custo_materiais_pecas"] = fato_om["custo_materiais_pecas"].fillna(0.0).round(2)
    fato_om["custo_total"] = fato_om["custo_total"].fillna(0.0).round(2)
    fato_om["codigo_modo_falha"] = fato_om["codigo_modo_falha"].fillna("SEM-APONTAMENTO")
    fato_om["descricao_modo_falha"] = fato_om["descricao_modo_falha"].fillna(
        "Em Carteira / Sem Apontamento"
    )
    fato_om["categoria_falha"] = fato_om["categoria_falha"].fillna(
        "Em Carteira / Sem Apontamento"
    )

    fato_custos = silver_custos.merge(
        silver_om[["id_om", "tag_equipamento", "data_abertura", "tipo_manutencao"]],
        on="id_om",
        how="inner",
    ).merge(
        dim_equipamento[["sk_equipamento", "tag_equipamento"]],
        on="tag_equipamento",
        how="inner",
    )
    fato_custos["sk_data_abertura"] = fato_custos["data_abertura"].dt.strftime("%Y%m%d").astype(int)
    fato_custos["data_abertura_date"] = fato_custos["data_abertura"].dt.date

    # 6. Gold: vw_backlog_semanal
    open_om = fato_om[fato_om["status"].isin(["Backlog", "Em Execução"])].merge(
        dim_equipamento[["sk_equipamento", "area_planta", "familia", "criticidade"]],
        on="sk_equipamento",
        how="inner",
    )
    abertura_ts = pd.to_datetime(open_om["data_abertura_date"])
    open_om["inicio_semana_abertura"] = (
        abertura_ts - pd.to_timedelta(abertura_ts.dt.day_of_week, unit="D")
    ).dt.date

    vw_backlog = (
        open_om.groupby(
            [
                "inicio_semana_abertura",
                "area_planta",
                "familia",
                "criticidade",
                "tipo_manutencao",
                "prioridade",
                "status",
            ],
            as_index=False,
        )
        .agg(
            qtd_ordens_abertas=("id_om", "count"),
            horas_hh_em_aberto=("horas_estimadas_hh", lambda s: round(float(s.sum()), 2)),
        )
    )
    vw_backlog["capacidade_semanal_planta_hh"] = 320.0
    vw_backlog["backlog_equivalente_semanas"] = (
        vw_backlog["horas_hh_em_aberto"] / 320.0
    ).round(2)

    # Gravação Parquet
    dim_equipamento.to_parquet(gold_dir / "dim_equipamento.parquet", index=False)
    dim_calendario.to_parquet(gold_dir / "dim_calendario.parquet", index=False)
    fato_om.to_parquet(gold_dir / "fato_ordens_manutencao.parquet", index=False)
    fato_custos.to_parquet(gold_dir / "fato_custos_manutencao.parquet", index=False)
    vw_backlog.to_parquet(gold_dir / "vw_backlog_semanal.parquet", index=False)
    quarantine_df.to_parquet(gold_dir / "silver_quarantine_ordens.parquet", index=False)

    return {
        "dim_equipamento": len(dim_equipamento),
        "dim_calendario": len(dim_calendario),
        "fato_ordens_manutencao": len(fato_om),
        "fato_custos_manutencao": len(fato_custos),
        "vw_backlog_semanal": len(vw_backlog),
        "silver_quarantine_ordens": len(quarantine_df),
    }


def main() -> None:
    root = Path(__file__).resolve().parents[2]
    parser = argparse.ArgumentParser(
        description="Materializa tabelas Gold localmente em Parquet para o Power BI."
    )
    parser.add_argument(
        "--raw-dir",
        type=Path,
        default=root / "data_generator" / "output",
        help="Diretório com os arquivos brutos CSV/JSONL.",
    )
    parser.add_argument(
        "--gold-dir",
        type=Path,
        default=root / "data" / "gold_parquet",
        help="Diretório de saída dos arquivos Parquet da camada Gold.",
    )
    args = parser.parse_args()
    counts = build_local_gold(raw_dir=args.raw_dir, gold_dir=args.gold_dir)

    print("=" * 72)
    print("CAMADA GOLD LOCAL (PARQUET) MATERIALIZADA COM SUCESSO")
    print("=" * 72)
    for table_name, rows in counts.items():
        print(f"{table_name:<28}: {rows} registros")
    print("=" * 72)


if __name__ == "__main__":
    main()
