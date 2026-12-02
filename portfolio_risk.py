"""Gross portfolio risk limits. Opposite positions are not assumed to hedge."""
import math
from dataclasses import dataclass
from typing import Sequence


@dataclass(frozen=True)
class Exposure:
    symbol: str
    group: str
    quantity: int
    risk_rub: float


def allowed_quantity(
    symbol: str,
    group: str,
    requested: int,
    risk_per_lot: float,
    exposures: Sequence[Exposure],
    group_limit_rub: float,
    fx_max_positions: int = 1,
) -> tuple[int, str]:
    if not group or not math.isfinite(group_limit_rub) or group_limit_rub <= 0:
        return 0, "Портфельный риск: недоступен лимит группы."
    if not math.isfinite(risk_per_lot) or risk_per_lot <= 0:
        return 0, "Портфельный риск: неизвестен риск одного контракта."
    active = [x for x in exposures if x.quantity > 0]
    if any(not math.isfinite(x.risk_rub) or x.risk_rub <= 0 for x in active):
        return 0, "Портфельный риск: неизвестен риск открытой позиции или заявки."
    if any(x.symbol == symbol for x in active):
        return 0, f"Портфельный риск: {symbol} уже занят позицией или заявкой."
    same = [x for x in active if x.group == group]
    if group == "fx" and len({x.symbol for x in same}) >= fx_max_positions:
        symbols = ", ".join(sorted({x.symbol for x in same}))
        return 0, f"Валютный риск уже занят: {symbols}. Допускается одна валютная позиция."
    used = sum(x.risk_rub for x in same)
    capacity = max(0, math.floor((group_limit_rub - used + 1e-8) / risk_per_lot))
    quantity = min(max(0, requested), capacity)
    if quantity < requested:
        label = {"fx": "валюты", "equity": "акции и индекс", "energy": "нефть и газ",
                 "gold": "золото", "commodities": "прочие товарные инструменты"}.get(group, "прочие инструменты")
        return quantity, (
            f"Риск группы «{label}»: занято {used:.2f} ₽ из {group_limit_rub:.2f} ₽; "
            f"доступно {quantity} из {requested} лот(а)."
        )
    return quantity, ""
