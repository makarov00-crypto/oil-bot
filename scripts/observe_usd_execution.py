"""Read-only USD contract comparison. Never sends or cancels an order."""
from __future__ import annotations

import argparse
import fcntl
import json
import math
import os
import sys
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))


def number(value):
    result = float(value.units) + float(value.nano) / 1e9
    if not math.isfinite(result):
        raise ValueError("Некорректное числовое значение")
    return result


def sweep(levels, quantity):
    remaining = quantity
    amount = 0.0
    for level in levels:
        price = number(level.price)
        if price <= 0 or int(level.quantity) <= 0:
            raise ValueError("Некорректная глубина книги заявок")
        take = min(remaining, int(level.quantity))
        amount += take * price
        remaining -= take
        if not remaining:
            return amount / quantity
    raise ValueError("Недостаточная глубина книги заявок")


def summarize_book(book, instrument, now):
    age = (now - book.orderbook_ts).total_seconds()
    if not -2 <= age <= 30:
        raise ValueError("Книга заявок устарела")
    tick = number(instrument.min_price_increment)
    tick_rub = number(instrument.min_price_increment_amount)
    if tick <= 0 or tick_rub <= 0:
        raise ValueError("Неизвестна стоимость шага")
    multiplier = tick_rub / tick
    bid = sweep(book.bids, 1)
    ask = sweep(book.asks, 1)
    if bid >= ask:
        raise ValueError("Пересечённая книга заявок")
    if any(number(a.price) > number(b.price) for a,b in zip(book.asks,book.asks[1:])) or any(
        number(a.price) < number(b.price) for a,b in zip(book.bids,book.bids[1:])
    ):
        raise ValueError("Уровни книги заявок не упорядочены")
    result = {"book_at": book.orderbook_ts.isoformat(), "age_seconds": age,
        "rub_per_point": multiplier, "bid": bid, "ask": ask,
        "bid_lots": int(book.bids[0].quantity), "ask_lots": int(book.asks[0].quantity),
        "spread_rub": round((ask-bid)*multiplier, 6)}
    try:
        result["roundtrip_book_cost_two_lots_rub"] = round((sweep(book.asks,2)-sweep(book.bids,2))*2*multiplier,6)
    except ValueError:
        result["roundtrip_book_cost_two_lots_rub"] = None
    return result


def collect(client, account_id, symbols, now=None):
    from tinkoff.invest import InstrumentIdType, GetOrderPriceRequest, OrderDirection
    clock = now or (lambda: datetime.now(timezone.utc))
    result = {"version": 1, "started_at": clock().isoformat(), "instruments": {},
        "purpose": "Наблюдение расходов исполнения; торговые решения не меняются"}
    for symbol in symbols:
        try:
            instrument = client.instruments.future_by(
                id_type=InstrumentIdType.INSTRUMENT_ID_TYPE_TICKER, class_code="SPBFUT", id=symbol).instrument
            if instrument.ticker != symbol or not instrument.api_trade_available_flag:
                raise ValueError("Контракт недоступен")
            if clock() >= instrument.last_trade_date:
                raise ValueError("Торги контрактом завершены")
            status = client.market_data.get_trading_status(instrument_id=instrument.uid)
            if not status.market_order_available_flag:
                raise ValueError("Рыночные заявки сейчас недоступны")
            book = client.market_data.get_order_book(instrument_id=instrument.uid, depth=10)
            row = summarize_book(book, instrument, clock())
            fees = []
            for direction, level in [(OrderDirection.ORDER_DIRECTION_BUY, book.asks[0]),
                                     (OrderDirection.ORDER_DIRECTION_SELL, book.bids[0])]:
                quote = client.orders.get_order_price(GetOrderPriceRequest(
                    account_id=account_id, instrument_id=instrument.uid, price=level.price,
                    direction=direction, quantity=1))
                if quote.executed_commission.currency.lower() != "rub":
                    raise ValueError("Комиссия не в рублях")
                fee = number(quote.executed_commission)
                if fee < 0: raise ValueError("Некорректная комиссия")
                fees.append(fee)
            row.update(status="ok", buy_fee_rub=fees[0], sell_fee_rub=fees[1],
                roundtrip_cost_rub=round(row["spread_rub"]+sum(fees),6),
                last_trade_date=instrument.last_trade_date.isoformat())
            result["instruments"][symbol] = row
        except Exception as error:
            # Do not log request metadata, credentials or account identifiers.
            result["instruments"][symbol] = {"status":"unavailable", "error_type":type(error).__name__}
    finished = clock()
    result["finished_at"] = finished.isoformat()
    rows = list(result["instruments"].values())
    stamps = [datetime.fromisoformat(r["book_at"]) for r in rows if r["status"] == "ok"]
    result["comparable"] = len(stamps) == len(symbols) and bool(stamps) and (
        max(stamps)-min(stamps)).total_seconds() <= 10 and all(-2 <= (finished-t).total_seconds() <= 30 for t in stamps)
    # Expiry or a missing quote in one contract must not discard other pairs.
    result["pair_comparable"] = {}
    for index, first in enumerate(symbols):
        for second in symbols[index+1:]:
            pair = [result["instruments"][s] for s in [first, second]]
            times = [datetime.fromisoformat(r["book_at"]) for r in pair if r["status"] == "ok"]
            result["pair_comparable"][first+"/"+second] = len(times) == 2 and (
                max(times)-min(times)).total_seconds() <= 10 and all(-2 <= (finished-t).total_seconds() <= 30 for t in times)
    return result


def main():
    parser = argparse.ArgumentParser(description="Наблюдение расходов долларовых контрактов без сделок")
    parser.add_argument("--symbols", nargs="+", default=["USDRUBF","SiZ6","SiH7"])
    parser.add_argument("--output-dir", type=Path, default=ROOT/"logs"/"usd_execution")
    args = parser.parse_args()
    if len(set(args.symbols)) != len(args.symbols) or not args.symbols:
        parser.error("Нужны уникальные инструменты")
    from dotenv import load_dotenv
    from tbank_invest import Client, get_target_by_name
    load_dotenv(ROOT/".env", override=False)
    token = os.environ.get("T_INVEST_TOKEN", "").strip()
    account = os.environ.get("T_INVEST_ACCOUNT_ID", "").strip()
    if not token or not account:
        raise SystemExit("Не настроен доступ к брокеру")
    os.umask(0o077)
    args.output_dir.mkdir(parents=True, exist_ok=True)
    with (args.output_dir/".lock").open("a") as lock:
        try: fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError: return
        with Client(token, target=get_target_by_name(os.getenv("T_INVEST_TARGET", "PROD"))) as client:
            result = collect(client, account, args.symbols)
        day = result["started_at"][:10]
        with (args.output_dir/(day+".jsonl")).open("a") as output:
            output.write(json.dumps(result,ensure_ascii=False)+"\n")
        print(json.dumps({"at":result["finished_at"],"comparable":result["comparable"],
            "instruments":{s:r["status"] for s,r in result["instruments"].items()}},ensure_ascii=False))


if __name__ == "__main__":
    main()
