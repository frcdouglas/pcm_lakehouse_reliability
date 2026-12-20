"""Gerador de dados sintéticos de Engenharia de Manutenção e Confiabilidade (SAP PM / CMMS).

Gera três arquivos brutos determinísticos (seed=42) para a camada Bronze:
1. equipamentos_raw.csv       -> Cadastro de ativos industriais (Criticidade ABC, famílias)
2. ordens_manutencao_raw.csv  -> Histórico de 24 meses de OMs (Corretiva, Preventiva, Backlog)
3. custos_falhas_raw.json     -> Apontamentos financeiros e códigos FMEA (JSON Lines p/ Spark)

Inclui:
- Padrão real de confiabilidade (Pareto 80/20 nos modos de falha e concentração de ~42% das
  paradas corretivas do último trimestre em 3 bombas críticas BOM-001, BOM-002 e BOM-003).
- Sujeira controlada (duplicatas, espaços/caixa mista, paradas negativas, datas invertidas,
  tags órfãs e custos nulos) para validar as regras de Data Quality da camada Silver.

Uso local ou em Job do Databricks (Unity Catalog Volumes):
    python data_generator/generate_mock_data.py
    python data_generator/generate_mock_data.py --output-dir /Volumes/pcm_catalog/bronze/landing
"""

from __future__ import annotations

import argparse
import json
import random
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any

import pandas as pd

try:
    from faker import Faker
except ImportError:  # Fallback leve caso executado em Serverless sem Faker pré-instalado
    Faker = None  # type: ignore[assignment,misc]

SEED = 42
START_DATE = datetime(2025, 1, 1, 6, 0, 0)
END_DATE = datetime(2026, 12, 15, 22, 0, 0)

BAD_ACTOR_PUMPS = ("BOM-001", "BOM-002", "BOM-003")

AREAS_PLANTAS = [
    ("Planta Norte - Britagem", "CC-1010-BRIT"),
    ("Planta Sul - Beneficiamento", "CC-2020-BENEF"),
    ("Utilidades Centrais", "CC-3030-UTIL"),
]

FAMILIAS_CONFIG: dict[str, dict[str, Any]] = {
    "Bomba": {
        "prefix": "BOM",
        "count": 18,
        "descricoes": [
            "Bomba Centrífuga de Polpa Principal",
            "Bomba de Recirculação Hidráulica",
            "Bomba Dosadora de Reagentes",
            "Bomba de Água de Resfriamento",
        ],
        "fabricantes": ["KSB", "Sulzer", "Grundfos", "Flowserve"],
    },
    "Motor": {
        "prefix": "MOT",
        "count": 16,
        "descricoes": [
            "Motor Elétrico Trifásico Alta Tensão",
            "Motor de Acionamento do Moinho",
            "Motor de Exaustão Industrial",
            "Motor Auxiliar de Bombeamento",
        ],
        "fabricantes": ["WEG", "Siemens", "ABB"],
    },
    "Compressor": {
        "prefix": "CMP",
        "count": 12,
        "descricoes": [
            "Compressor de Ar Parafuso Rotativo",
            "Compressor Centrífugo de Processo",
            "Compressor Pneumático de Instrumentação",
        ],
        "fabricantes": ["Atlas Copco", "Ingersoll Rand", "Kaeser"],
    },
    "Esteira": {
        "prefix": "EST",
        "count": 14,
        "descricoes": [
            "Esteira Transportadora de Minério",
            "Correia Alimentadora do Britador",
            "Esteira de Transferência de Pátio",
        ],
        "fabricantes": ["Metso", "Continental", "Sandvik"],
    },
}

# Modos de falha FMEA com pesos de Pareto (~81% concentrados nos 4 primeiros)
FMEA_MODOS_FALHA: list[tuple[str, str, float]] = [
    ("FAL-01", "Vazamento em Selo Mecânico", 0.31),
    ("FAL-02", "Desgaste Prematuro de Rolamento", 0.24),
    ("FAL-03", "Superaquecimento / Sobrecarga Elétrica", 0.15),
    ("FAL-04", "Desalinhamento / Vibração Excessiva", 0.11),
    ("FAL-05", "Desgaste de Correia / Rolo Transportador", 0.07),
    ("FAL-06", "Entupimento / Cavitação Hidráulica", 0.05),
    ("FAL-07", "Falha de Instrumentação / Sensor", 0.04),
    ("FAL-08", "Vazamento Pneumático / Válvula", 0.03),
]


@dataclass
class GeneratedDatasets:
    """Contêiner com os DataFrames/registros brutos gerados."""

    equipamentos_df: pd.DataFrame
    ordens_df: pd.DataFrame
    custos_records: list[dict[str, Any]]


def _set_seeds(seed: int = SEED) -> Any:
    random.seed(seed)
    if Faker is not None:
        fake = Faker("pt_BR")
        Faker.seed(seed)
        return fake
    return None


def generate_equipamentos(fake: Any) -> tuple[pd.DataFrame, dict[str, dict[str, Any]]]:
    """Gera cadastro de 60 equipamentos limpos + anomalias controladas para a camada Bronze."""
    rows: list[dict[str, Any]] = []
    clean_lookup: dict[str, dict[str, Any]] = {}

    for familia, cfg in FAMILIAS_CONFIG.items():
        prefix = cfg["prefix"]
        for idx in range(1, cfg["count"] + 1):
            tag = f"{prefix}-{idx:03d}"

            if tag in BAD_ACTOR_PUMPS:
                criticidade = "A"
                area_planta, centro_custo = AREAS_PLANTAS[1]  # Planta Sul - Beneficiamento
            else:
                criticidade = random.choices(["A", "B", "C"], weights=[0.22, 0.48, 0.30], k=1)[0]
                area_planta, centro_custo = random.choice(AREAS_PLANTAS)

            horas_op = 24.0 if criticidade == "A" else (20.0 if criticidade == "B" else 16.0)
            if fake is not None:
                install_date = fake.date_between(start_date="-9y", end_date="-1y")
            else:
                install_date = date(2017, 1, 15) + timedelta(days=random.randint(0, 2900))
            descricao = f"{random.choice(cfg['descricoes'])} {idx:02d}"
            fabricante = random.choice(cfg["fabricantes"])

            record = {
                "tag_equipamento": tag,
                "descricao": descricao,
                "familia": familia,
                "criticidade": criticidade,
                "area_planta": area_planta,
                "fabricante": fabricante,
                "data_instalacao": install_date.isoformat(),
                "horas_operacao_padrao_dia": horas_op,
            }
            rows.append(record)
            clean_lookup[tag] = {**record, "centro_custo": centro_custo}

    # Sujeira controlada: 3 registros duplicados (simulando reenvio de carga cadastral)
    for dup_tag in ("BOM-005", "MOT-003", "CMP-002"):
        dup_row = dict(clean_lookup[dup_tag])
        dup_row.pop("centro_custo")
        dup_row["tag_equipamento"] = f"  {dup_tag.lower()} "
        rows.append(dup_row)

    return pd.DataFrame(rows), clean_lookup


def _pick_failure_mode(familia: str, is_bad_actor: bool) -> tuple[str, str]:
    if is_bad_actor:
        # Bombas vilãs sofrem majoritariamente de selo mecânico e rolamento
        choices = FMEA_MODOS_FALHA[:2] + [FMEA_MODOS_FALHA[5]]
        weights = [0.58, 0.32, 0.10]
        idx = random.choices(range(len(choices)), weights=weights, k=1)[0]
        return choices[idx][0], choices[idx][1]

    codes = [(c, d) for c, d, _ in FMEA_MODOS_FALHA]
    weights = [w for _, _, w in FMEA_MODOS_FALHA]
    chosen = random.choices(codes, weights=weights, k=1)[0]
    return chosen


def generate_ordens_e_custos(
    clean_equipamentos: dict[str, dict[str, Any]],
) -> tuple[pd.DataFrame, list[dict[str, Any]]]:
    """Gera histórico de 24 meses de Ordens de Manutenção e Apontamentos de Falhas/Custos."""
    ordens: list[dict[str, Any]] = []
    custos: list[dict[str, Any]] = []

    tags_normais = [t for t in clean_equipamentos if t not in BAD_ACTOR_PUMPS]
    total_seconds = int((END_DATE - START_DATE).total_seconds())

    om_seq = 1
    apt_seq = 1

    def next_om_id(dt: datetime) -> str:
        nonlocal om_seq
        om_id = f"OM-{dt.year}-{om_seq:05d}"
        om_seq += 1
        return om_id

    # 1. Ordens históricas concluídas (Preventivas, Preditivas e Corretivas regulares)
    for _ in range(2150):
        offset_sec = random.randint(0, total_seconds - 7 * 86400)
        dt_abertura = START_DATE + timedelta(seconds=offset_sec)

        tag = random.choice(tags_normais)
        eqp = clean_equipamentos[tag]
        crit = eqp["criticidade"]

        tipo = random.choices(
            ["Preventiva", "Corretiva", "Preditiva"],
            weights=[0.55, 0.28, 0.17],
            k=1,
        )[0]

        if tipo == "Corretiva":
            prioridade = (
                "1 - Emergência"
                if crit == "A"
                else random.choice(["2 - Alta", "3 - Média"])
            )
            espera_horas = random.uniform(0.3, 3.0) if crit == "A" else random.uniform(1.0, 8.0)
            reparo_horas = random.uniform(2.0, 9.5)
            dt_inicio = dt_abertura + timedelta(hours=espera_horas)
            dt_encerramento = dt_inicio + timedelta(hours=reparo_horas)
            dt_programada = dt_abertura.date()
            tempo_parada = round(espera_horas + reparo_horas, 2)
            hh_estimadas = round(reparo_horas * random.uniform(1.5, 2.5), 1)
            cod_falha, desc_falha = _pick_failure_mode(eqp["familia"], is_bad_actor=False)
            custo_mo = round(hh_estimadas * random.uniform(95.0, 145.0), 2)
            custo_mat = round(random.uniform(450.0, 4800.0), 2)
        elif tipo == "Preventiva":
            prioridade = "3 - Média" if crit in ("A", "B") else "4 - Baixa"
            dias_prog = random.randint(2, 10)
            dt_prog_dt = dt_abertura + timedelta(days=dias_prog)
            dt_programada = dt_prog_dt.date()
            # ~86% de aderência ao prazo programado
            atraso_dias = 0 if random.random() < 0.86 else random.randint(1, 6)
            dt_inicio = dt_prog_dt + timedelta(days=atraso_dias, hours=random.uniform(0, 4))
            reparo_horas = random.uniform(1.5, 5.0)
            dt_encerramento = dt_inicio + timedelta(hours=reparo_horas)
            tempo_parada = round(reparo_horas, 2)
            hh_estimadas = round(reparo_horas * 2.0, 1)
            cod_falha, desc_falha = ("MAN-00", "Manutenção Preventiva Programada")
            custo_mo = round(hh_estimadas * random.uniform(80.0, 115.0), 2)
            custo_mat = round(random.uniform(150.0, 1400.0), 2)
        else:  # Preditiva
            prioridade = "2 - Alta" if crit == "A" else "3 - Média"
            dt_prog_dt = dt_abertura + timedelta(days=random.randint(1, 5))
            dt_programada = dt_prog_dt.date()
            dt_inicio = dt_prog_dt + timedelta(hours=random.uniform(0, 6))
            reparo_horas = random.uniform(1.0, 3.5)
            dt_encerramento = dt_inicio + timedelta(hours=reparo_horas)
            # Inspeções/intervenções preditivas têm parada mínima ou zero
            tempo_parada = round(random.choice([0.0, 0.5, 1.5]), 2)
            hh_estimadas = round(reparo_horas * 1.5, 1)
            cod_falha, desc_falha = ("MAN-01", "Intervenção Preditiva / Monitoramento")
            custo_mo = round(hh_estimadas * random.uniform(110.0, 160.0), 2)
            custo_mat = round(random.uniform(80.0, 950.0), 2)

        if dt_encerramento > END_DATE:
            continue

        om_id = next_om_id(dt_abertura)
        ordens.append(
            {
                "id_om": om_id,
                "tag_equipamento": tag,
                "tipo_manutencao": tipo,
                "prioridade": prioridade,
                "data_abertura": dt_abertura.strftime("%Y-%m-%d %H:%M:%S"),
                "data_programada": dt_programada.isoformat(),
                "data_inicio": dt_inicio.strftime("%Y-%m-%d %H:%M:%S"),
                "data_encerramento": dt_encerramento.strftime("%Y-%m-%d %H:%M:%S"),
                "tempo_parada_horas": tempo_parada,
                "horas_estimadas_hh": hh_estimadas,
                "status": "Concluída",
            }
        )
        custos.append(
            {
                "id_apontamento": f"APT-{apt_seq:05d}",
                "id_om": om_id,
                "centro_custo": eqp["centro_custo"],
                "custo_mao_de_obra": custo_mo,
                "custo_materiais_pecas": custo_mat,
                "codigo_modo_falha": cod_falha,
                "descricao_modo_falha": desc_falha,
            }
        )
        apt_seq += 1

    # 2. Padrão de Negócio ("Vilões de Confiabilidade"): BOM-001, BOM-002 e BOM-003
    # Concentram ~42% do tempo de parada corretiva especialmente no 4º trimestre de 2026
    for year in (2025, 2026):
        for month in range(1, 13):
            is_q4_2026 = year == 2026 and month >= 10
            failures_in_month = 7 if is_q4_2026 else 3
            max_day = 13 if (year == 2026 and month == 12) else 27
            for _ in range(failures_in_month):
                tag = random.choice(BAD_ACTOR_PUMPS)
                eqp = clean_equipamentos[tag]
                day = random.randint(1, max_day)
                dt_abertura = datetime(
                    year, month, day, random.randint(1, 14), random.randint(0, 59)
                )
                espera_h = random.uniform(1.5, 3.5)
                reparo_h = random.uniform(13.5, 19.5) if is_q4_2026 else random.uniform(10.0, 15.0)
                dt_inicio = dt_abertura + timedelta(hours=espera_h)
                dt_encerramento = dt_inicio + timedelta(hours=reparo_h)
                tempo_parada = round(espera_h + reparo_h, 2)
                hh_estimadas = round(reparo_h * 2.5, 1)
                cod_falha, desc_falha = _pick_failure_mode("Bomba", is_bad_actor=True)

                om_id = next_om_id(dt_abertura)
                ordens.append(
                    {
                        "id_om": om_id,
                        "tag_equipamento": tag,
                        "tipo_manutencao": "Corretiva",
                        "prioridade": "1 - Emergência",
                        "data_abertura": dt_abertura.strftime("%Y-%m-%d %H:%M:%S"),
                        "data_programada": dt_abertura.date().isoformat(),
                        "data_inicio": dt_inicio.strftime("%Y-%m-%d %H:%M:%S"),
                        "data_encerramento": dt_encerramento.strftime("%Y-%m-%d %H:%M:%S"),
                        "tempo_parada_horas": tempo_parada,
                        "horas_estimadas_hh": hh_estimadas,
                        "status": "Concluída",
                    }
                )
                custos.append(
                    {
                        "id_apontamento": f"APT-{apt_seq:05d}",
                        "id_om": om_id,
                        "centro_custo": eqp["centro_custo"],
                        "custo_mao_de_obra": round(hh_estimadas * random.uniform(130.0, 175.0), 2),
                        "custo_materiais_pecas": round(random.uniform(3200.0, 9500.0), 2),
                        "codigo_modo_falha": cod_falha,
                        "descricao_modo_falha": desc_falha,
                    }
                )
                apt_seq += 1

    # 3. Carteira Aberta (Backlog e Em Execução nas últimas 6 semanas até Dez/2026)
    all_tags = list(clean_equipamentos.keys())
    for i in range(165):
        dias_atras = random.randint(0, 42)
        dt_abertura = END_DATE - timedelta(days=dias_atras, hours=random.randint(1, 12))
        tag = random.choice(all_tags)
        eqp = clean_equipamentos[tag]
        tipo = random.choices(
            ["Preventiva", "Preditiva", "Corretiva"],
            weights=[0.52, 0.28, 0.20],
            k=1,
        )[0]
        status = "Em Execução" if (i < 28 and dias_atras <= 5) else "Backlog"
        prioridade = (
            "1 - Emergência"
            if (tipo == "Corretiva" and eqp["criticidade"] == "A")
            else random.choice(["2 - Alta", "3 - Média", "4 - Baixa"])
        )
        dt_programada = (dt_abertura + timedelta(days=random.randint(2, 14))).date()
        hh_estimadas = round(random.uniform(4.0, 18.0), 1)
        dt_inicio_str = (
            (dt_abertura + timedelta(hours=4)).strftime("%Y-%m-%d %H:%M:%S")
            if status == "Em Execução"
            else None
        )

        om_id = next_om_id(dt_abertura)
        ordens.append(
            {
                "id_om": om_id,
                "tag_equipamento": tag,
                "tipo_manutencao": tipo,
                "prioridade": prioridade,
                "data_abertura": dt_abertura.strftime("%Y-%m-%d %H:%M:%S"),
                "data_programada": dt_programada.isoformat(),
                "data_inicio": dt_inicio_str,
                "data_encerramento": None,
                "tempo_parada_horas": 0.0,
                "horas_estimadas_hh": hh_estimadas,
                "status": status,
            }
        )

    # 4. Injeção de Sujeira Controlada (Teste de Data Quality na Camada Silver)
    # 4a. Espaços e caixa baixa em tags válidas (devem ser recuperadas via UPPER(TRIM()))
    for idx in range(0, 25):
        ordens[idx]["tag_equipamento"] = f"  {ordens[idx]['tag_equipamento'].lower()}  "

    # 4b. Custos nulos em apontamentos válidos (devem ser tratados via COALESCE(..., 0))
    for idx in range(0, 40, 2):
        custos[idx]["custo_materiais_pecas"] = None
        custos[idx + 1]["custo_mao_de_obra"] = None

    # 4c. Duplicatas exatas de OMs e Apontamentos (devem ser removidas via QUALIFY ROW_NUMBER)
    for idx in range(30, 75):
        ordens.append(dict(ordens[idx]))
    for idx in range(10, 40):
        custos.append(dict(custos[idx]))

    # 4d. Anomalias graves em OMs que DEVEM ser filtradas/quarentenadas na Silver:
    # - 12 OMs com data_encerramento < data_abertura
    for i in range(12):
        ordens.append(
            {
                "id_om": f"OM-ERR-DATA-{i + 1:03d}",
                "tag_equipamento": "BOM-004",
                "tipo_manutencao": "Corretiva",
                "prioridade": "2 - Alta",
                "data_abertura": "2026-05-10 14:00:00",
                "data_programada": "2026-05-10",
                "data_inicio": "2026-05-10 10:00:00",
                "data_encerramento": "2026-05-09 18:00:00",  # Inválida (< abertura)
                "tempo_parada_horas": 4.0,
                "horas_estimadas_hh": 6.0,
                "status": "Concluída",
            }
        )

    # - 10 OMs com tempo_parada_horas negativo
    for i in range(10):
        ordens.append(
            {
                "id_om": f"OM-ERR-PARADA-{i + 1:03d}",
                "tag_equipamento": "MOT-002",
                "tipo_manutencao": "Preventiva",
                "prioridade": "3 - Média",
                "data_abertura": "2026-06-15 08:00:00",
                "data_programada": "2026-06-16",
                "data_inicio": "2026-06-16 08:00:00",
                "data_encerramento": "2026-06-16 11:00:00",
                "tempo_parada_horas": -3.5,  # Inválido (< 0)
                "horas_estimadas_hh": 5.0,
                "status": "Concluída",
            }
        )

    # - 10 OMs com tag_equipamento inexistente no cadastro (órfãs)
    for i in range(10):
        ordens.append(
            {
                "id_om": f"OM-ERR-TAG-{i + 1:03d}",
                "tag_equipamento": f"EQP-99{i}",  # Não existe em dim_equipamento
                "tipo_manutencao": "Corretiva",
                "prioridade": "2 - Alta",
                "data_abertura": "2026-07-20 09:00:00",
                "data_programada": "2026-07-20",
                "data_inicio": "2026-07-20 10:00:00",
                "data_encerramento": "2026-07-20 14:00:00",
                "tempo_parada_horas": 5.0,
                "horas_estimadas_hh": 8.0,
                "status": "Concluída",
            }
        )

    return pd.DataFrame(ordens), custos


def generate_all(output_dir: Path | None = None, seed: int = SEED) -> GeneratedDatasets:
    """Executa a geração completa e opcionalmente persiste os arquivos brutos CSV e JSONL."""
    fake = _set_seeds(seed)
    equipamentos_df, clean_equipamentos = generate_equipamentos(fake)
    ordens_df, custos_records = generate_ordens_e_custos(clean_equipamentos)

    if output_dir is not None:
        output_dir.mkdir(parents=True, exist_ok=True)
        eqp_path = output_dir / "equipamentos_raw.csv"
        om_path = output_dir / "ordens_manutencao_raw.csv"
        custos_path = output_dir / "custos_falhas_raw.json"

        equipamentos_df.to_csv(eqp_path, index=False, encoding="utf-8")
        ordens_df.to_csv(om_path, index=False, encoding="utf-8")

        # Formato JSON Lines (NDJSON): ideal para ingestão nativa no Spark/Databricks
        with custos_path.open("w", encoding="utf-8") as fp:
            for record in custos_records:
                fp.write(json.dumps(record, ensure_ascii=False) + "\n")

    return GeneratedDatasets(
        equipamentos_df=equipamentos_df,
        ordens_df=ordens_df,
        custos_records=custos_records,
    )


def _print_summary(datasets: GeneratedDatasets, output_dir: Path) -> None:
    om = datasets.ordens_df.copy()
    om["tag_clean"] = om["tag_equipamento"].str.strip().str.upper()

    # Filtra apenas registros limpos para pré-visualizar o insight real da camada Gold
    valid_tags = set(datasets.equipamentos_df["tag_equipamento"].str.strip().str.upper())
    clean_om = om.drop_duplicates(subset=["id_om"]).copy()
    clean_om = clean_om[
        (clean_om["tempo_parada_horas"] >= 0)
        & (clean_om["tag_clean"].isin(valid_tags))
        & (~clean_om["id_om"].str.startswith("OM-ERR-"))
    ]

    q4_corr = clean_om[
        (clean_om["tipo_manutencao"] == "Corretiva")
        & (clean_om["data_abertura"] >= "2026-10-01")
    ]
    total_q4_parada = q4_corr["tempo_parada_horas"].sum()
    bad_actors_parada = q4_corr[q4_corr["tag_clean"].isin(BAD_ACTOR_PUMPS)][
        "tempo_parada_horas"
    ].sum()
    pct_bad_actors = (bad_actors_parada / total_q4_parada * 100) if total_q4_parada else 0.0

    print("=" * 72)
    print("DADOS SINTÉTICOS GERADOS COM SUCESSO (SAP PM / CMMS SIMULADO)")
    print("=" * 72)
    print(f"Diretório de saída        : {output_dir.resolve()}")
    print(
        f"equipamentos_raw.csv      : {len(datasets.equipamentos_df)} linhas "
        "(60 ativos + 3 dups)"
    )
    print(f"ordens_manutencao_raw.csv : {len(datasets.ordens_df)} linhas brutas")
    print(f"custos_falhas_raw.json    : {len(datasets.custos_records)} apontamentos JSONL")
    print("-" * 72)
    print(f"Ordens limpas esperadas   : {len(clean_om)} OMs após regras da Silver")
    print(
        f"Insight Q4/2026 (3 Bombas): {pct_bad_actors:.1f}% do tempo de parada corretiva "
        f"concentrado em {', '.join(BAD_ACTOR_PUMPS)}"
    )
    print("=" * 72)


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Gera arquivos brutos sintéticos de PCM (CSV e JSONL) para a camada Bronze."
    )
    default_out = Path(__file__).resolve().parent / "output"
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=default_out,
        help=f"Diretório de destino dos arquivos brutos (padrão: {default_out})",
    )
    parser.add_argument(
        "--seed",
        type=int,
        default=SEED,
        help="Seed determinística para reprodutibilidade (padrão: 42)",
    )
    args = parser.parse_args()

    datasets = generate_all(output_dir=args.output_dir, seed=args.seed)
    _print_summary(datasets, args.output_dir)


if __name__ == "__main__":
    main()
