#!/usr/bin/env python3
"""Map для Hadoop Streaming: строка CSV -> "type<TAB>1<TAB>amount_cents".

Битые строки пропускаются и считаются в пользовательских счётчиках группы HW3:
BAD_LINES - всего, BAD_<ПРИЧИНА> - по причинам. Счётчики копятся в памяти и
уходят в stderr одной пачкой в конце, а не строкой на каждое событие.

Сумма - целые копейки, без float. Только stdlib, Python 3.10.
"""

import re
import sys
from collections import Counter
from datetime import datetime
from decimal import Decimal, InvalidOperation

HEADER = "event_id,user_id,type,produced_at,amount"
GROUP = "HW3"
TYPE_RE = re.compile(r"[a-z_]{1,32}")
TS_FORMAT = "%Y-%m-%dT%H:%M:%SZ"
MAX_AMOUNT = Decimal(1_000_000_000)


def is_uint(s: str) -> bool:
    return s.isascii() and s.isdigit()


def parse_amount(s: str):
    """Неотрицательное число, не больше двух знаков после точки -> копейки, иначе None."""
    try:
        d = Decimal(s)
    except InvalidOperation:
        return None
    if not d.is_finite() or d < 0 or d > MAX_AMOUNT or d.as_tuple().exponent < -2:
        return None
    return int(d * 100)


def parse(line: str):
    """(type, cents) для корректной строки, иначе причина - строка."""
    fields = line.split(",")
    if len(fields) != 5:
        return "fields"
    event_id, user_id, kind, produced_at, amount = fields
    if not is_uint(event_id):
        return "event_id"
    if not is_uint(user_id) or int(user_id) == 0:
        return "user_id"
    if not TYPE_RE.fullmatch(kind):
        return "type"
    try:
        datetime.strptime(produced_at, TS_FORMAT)
    except ValueError:
        return "produced_at"
    cents = parse_amount(amount)
    if cents is None:
        return "amount"
    return kind, cents


def run(stdin, stdout, stderr) -> Counter:
    bad = Counter()
    for raw in stdin:
        line = raw.rstrip("\r\n")
        if line == HEADER:
            continue
        res = parse(line)
        if isinstance(res, str):
            bad[res] += 1
            continue
        kind, cents = res
        stdout.write(f"{kind}\t1\t{cents}\n")
    stderr.write(f"reporter:counter:{GROUP},BAD_LINES,{sum(bad.values())}\n")
    for reason, n in sorted(bad.items()):
        stderr.write(f"reporter:counter:{GROUP},BAD_{reason.upper()},{n}\n")
    stderr.flush()
    return bad


if __name__ == "__main__":
    run(sys.stdin, sys.stdout, sys.stderr)
