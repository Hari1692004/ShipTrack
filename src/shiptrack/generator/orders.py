"""Orders and their lines for one order date."""

from collections.abc import Iterator
from dataclasses import dataclass
from datetime import date
from random import Random

from shiptrack.generator import reference as ref
from shiptrack.generator.clock import day_start, timestamp
from shiptrack.generator.randomness import cumulative, pick, skewed

ORDER_COLUMNS = ("order_id", "customer_id", "ordered_at", "service_level", "promised_at")
LINE_COLUMNS = ("order_id", "line_no", "product_id", "category", "quantity", "unit_price")

_LEVEL_WEIGHTS = cumulative([level.order_share for level in ref.SERVICE_LEVELS])
_CATEGORY_WEIGHTS = cumulative([share for _, share, _ in ref.CATEGORIES])
_LINE_COUNTS = (1, 2, 3, 4, 5)
_LINE_WEIGHTS = cumulative([0.35, 0.25, 0.20, 0.12, 0.08])


@dataclass(frozen=True, slots=True)
class OrderLine:
    line_no: int
    product_id: str
    category: str
    quantity: int
    price_paise: int


@dataclass(frozen=True, slots=True)
class Order:
    number: str
    customer_id: str
    ordered_at: int
    promised_at: int
    level: ref.ServiceLevel
    lines: tuple[OrderLine, ...]

    @property
    def order_id(self) -> str:
        return f"ORD{self.number}"


def customer_id(index: int) -> str:
    return f"CUS{index:07d}"


def build_orders(
    rng: Random, profile: ref.Profile, order_date: date, shard: int
) -> Iterator[Order]:
    """Yield one shard of a day's orders."""
    first = shard * profile.orders_per_shard
    last = min(first + profile.orders_per_shard, profile.orders_per_day)
    midnight = day_start(order_date)
    for index in range(first, last):
        level = pick(rng, ref.SERVICE_LEVELS, _LEVEL_WEIGHTS)
        ordered_at = midnight + rng.randrange(ref.DAY)
        yield Order(
            number=f"{order_date:%Y%m%d}{index:07d}",
            customer_id=customer_id(rng.randrange(profile.customers)),
            ordered_at=ordered_at,
            promised_at=ordered_at + level.promise_hours * ref.HOUR,
            level=level,
            lines=_build_lines(rng),
        )


def _build_lines(rng: Random) -> tuple[OrderLine, ...]:
    count = pick(rng, _LINE_COUNTS, _LINE_WEIGHTS)
    return tuple(_build_line(rng, number) for number in range(1, count + 1))


def _build_line(rng: Random, number: int) -> OrderLine:
    category, _, typical_price = pick(rng, ref.CATEGORIES, _CATEGORY_WEIGHTS)
    product = rng.randrange(ref.PRODUCTS_PER_CATEGORY)
    return OrderLine(
        line_no=number,
        product_id=f"{category}-{product:03d}",
        category=category,
        quantity=skewed(rng, 1, 6),
        # Each product has one price, between 50% and 148% of its category's typical price.
        price_paise=typical_price * (50 + 2 * product) // 100,
    )


def order_row(order: Order) -> tuple[str, ...]:
    return (
        order.order_id,
        order.customer_id,
        timestamp(order.ordered_at),
        order.level.name,
        timestamp(order.promised_at),
    )


def line_rows(order: Order) -> Iterator[tuple[str, ...]]:
    for line in order.lines:
        yield (
            order.order_id,
            str(line.line_no),
            line.product_id,
            line.category,
            str(line.quantity),
            rupees(line.price_paise),
        )


def rupees(paise: int) -> str:
    return f"{paise // 100}.{paise % 100:02d}"
