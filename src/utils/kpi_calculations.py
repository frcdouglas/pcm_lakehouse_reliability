"""Cálculos oficiais de KPIs de Engenharia de Confiabilidade e Manutenção (PCM).

Este módulo centraliza as fórmulas matemáticas de referência do projeto (norma NBR 5462),
garantindo consistência entre os testes unitários automatizados no CI (GitHub Actions)
e as medidas DAX implementadas no modelo semântico do Power BI:

- MTBF (Mean Time Between Failures / Tempo Médio Entre Falhas)
- MTTR (Mean Time To Repair / Tempo Médio Para Reparo)
- Disponibilidade Física Inerente (%)
- % Manutenção Planejada vs. Corretiva
- Backlog de Manutenção ( em Semanas )
- Aderência ao Plano Preventivo (%)
"""

from __future__ import annotations


def _validate_non_negative(**kwargs: float | int) -> None:
    for name, value in kwargs.items():
        if value < 0:
            raise ValueError(f"O parâmetro '{name}' não pode ser negativo (recebido: {value}).")


def calculate_mtbf(
    available_hours: float,
    corrective_downtime_hours: float,
    corrective_failures: int,
) -> float:
    """Calcula o MTBF (Tempo Médio Entre Falhas) em horas.

    Fórmula (NBR 5462):
        Horas Operadas = max(0, Horas Disponíveis - Tempo Total de Parada Corretiva)
        MTBF = Horas Operadas / Número de Falhas Corretivas

    Caso não ocorram falhas corretivas no período (`corrective_failures == 0`),
    retorna o total de horas operadas no período.
    """
    _validate_non_negative(
        available_hours=available_hours,
        corrective_downtime_hours=corrective_downtime_hours,
        corrective_failures=corrective_failures,
    )
    operating_hours = max(0.0, float(available_hours) - float(corrective_downtime_hours))
    if corrective_failures == 0:
        return round(operating_hours, 2)
    return round(operating_hours / corrective_failures, 2)


def calculate_mttr(
    corrective_downtime_hours: float,
    corrective_failures: int,
) -> float:
    """Calcula o MTTR (Tempo Médio Para Reparo) em horas.

    Fórmula:
        MTTR = Tempo Total de Parada Corretiva / Número de Falhas Corretivas
    """
    _validate_non_negative(
        corrective_downtime_hours=corrective_downtime_hours,
        corrective_failures=corrective_failures,
    )
    if corrective_failures == 0:
        return 0.0
    return round(float(corrective_downtime_hours) / corrective_failures, 2)


def calculate_physical_availability(mtbf: float, mttr: float) -> float:
    """Calcula a Disponibilidade Física (%) a partir do MTBF e MTTR.

    Fórmula:
        Disponibilidade (%) = (MTBF / (MTBF + MTTR)) * 100
    """
    _validate_non_negative(mtbf=mtbf, mttr=mttr)
    denominator = float(mtbf) + float(mttr)
    if denominator == 0.0:
        return 0.0
    return round((float(mtbf) / denominator) * 100.0, 2)


def calculate_planned_maintenance_pct(planned_orders: int, total_orders: int) -> float:
    """Calcula o percentual de Manutenção Planejada (Preventiva + Preditiva) sobre o total."""
    _validate_non_negative(planned_orders=planned_orders, total_orders=total_orders)
    if planned_orders > total_orders:
        raise ValueError("O número de ordens planejadas não pode exceder o total de ordens.")
    if total_orders == 0:
        return 0.0
    return round((planned_orders / total_orders) * 100.0, 2)


def calculate_backlog_weeks(
    open_estimated_hh: float,
    weekly_team_capacity_hh: float,
) -> float:
    """Calcula o Backlog de Manutenção em semanas equivalentes de trabalho da equipe.

    Fórmula:
        Backlog (Semanas) = Horas HH em Aberto / Capacidade Semanal HH da Equipe
    """
    _validate_non_negative(
        open_estimated_hh=open_estimated_hh,
        weekly_team_capacity_hh=weekly_team_capacity_hh,
    )
    if weekly_team_capacity_hh == 0.0:
        raise ValueError("A capacidade semanal da equipe deve ser maior que zero.")
    return round(float(open_estimated_hh) / float(weekly_team_capacity_hh), 2)


def calculate_preventive_adherence_pct(
    on_time_preventive_orders: int,
    completed_preventive_orders: int,
) -> float:
    """Calcula o índice de aderência ao plano de manutenção preventiva (%)."""
    _validate_non_negative(
        on_time_preventive_orders=on_time_preventive_orders,
        completed_preventive_orders=completed_preventive_orders,
    )
    if on_time_preventive_orders > completed_preventive_orders:
        raise ValueError(
            "Ordens preventivas no prazo não podem exceder o total de preventivas concluídas."
        )
    if completed_preventive_orders == 0:
        return 0.0
    return round((on_time_preventive_orders / completed_preventive_orders) * 100.0, 2)
