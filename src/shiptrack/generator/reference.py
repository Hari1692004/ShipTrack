"""Fixed facts about the synthetic business, and the rates that shape it.

Late rates per shipping mode come from a published analysis of the DataCo Smart Supply
Chain dataset (Constante, Silva and Pereira, CC BY 4.0), not from the raw file:
https://dev.to/sugnikm/how-i-built-a-late-delivery-risk-predictor-for-apl-logistics-what-a-95-delay-rate-in-first-class-1d11
Everything else here is an assumption.
"""

from dataclasses import dataclass
from datetime import date

HOUR = 3600
DAY = 24 * HOUR

# The business opens on this date: no orders exist before it.
FIRST_DATE = date(2026, 1, 1)
# From this arrival date, shipment events carry one extra column.
NEW_COLUMN_DATE = date(2026, 1, 16)
NEW_COLUMN = "scan_device"
SCAN_DEVICES = ("HANDHELD", "FIXED", "MOBILE_APP")


@dataclass(frozen=True, slots=True)
class Profile:
    name: str
    orders_per_day: int
    customers: int
    orders_per_shard: int = 10_000

    @property
    def shards(self) -> int:
        return -(-self.orders_per_day // self.orders_per_shard)


# One order is one shipment, and a shipment has about seven events.
PROFILES = {
    profile.name: profile
    for profile in (
        Profile("tiny", orders_per_day=280, customers=1_000),
        Profile("normal", orders_per_day=140_000, customers=200_000),
        Profile("large", orders_per_day=1_400_000, customers=1_000_000),
    )
}


@dataclass(frozen=True, slots=True)
class ServiceLevel:
    name: str
    order_share: float
    promise_hours: int
    late_rate: float
    rate_per_kg: int  # paise


SERVICE_LEVELS = (
    ServiceLevel("SAME_DAY", 0.05, 12, 0.457, 9_000),
    ServiceLevel("FIRST_CLASS", 0.15, 24, 0.953, 6_500),
    ServiceLevel("SECOND_CLASS", 0.20, 48, 0.766, 4_500),
    ServiceLevel("STANDARD", 0.60, 96, 0.381, 3_000),
)

# Added to the late rate. They sum to zero, so each service level keeps its own rate.
CARRIER_LATE_OFFSET = {"CR01": -0.04, "CR02": -0.02, "CR03": 0.0, "CR04": 0.02, "CR05": 0.04}
CARRIERS = tuple(CARRIER_LATE_OFFSET)

CITIES = (
    ("Mumbai", "Maharashtra"),
    ("Delhi", "Delhi"),
    ("Bengaluru", "Karnataka"),
    ("Hyderabad", "Telangana"),
    ("Chennai", "Tamil Nadu"),
    ("Kolkata", "West Bengal"),
    ("Pune", "Maharashtra"),
    ("Ahmedabad", "Gujarat"),
    ("Jaipur", "Rajasthan"),
    ("Lucknow", "Uttar Pradesh"),
    ("Nagpur", "Maharashtra"),
    ("Indore", "Madhya Pradesh"),
    ("Kochi", "Kerala"),
    ("Coimbatore", "Tamil Nadu"),
    ("Visakhapatnam", "Andhra Pradesh"),
    ("Bhubaneswar", "Odisha"),
    ("Patna", "Bihar"),
    ("Guwahati", "Assam"),
    ("Chandigarh", "Chandigarh"),
    ("Surat", "Gujarat"),
)
LOCATIONS = tuple(f"LOC{number:02d}" for number in range(1, len(CITIES) + 1))
ORIGINS = LOCATIONS[:5]
HUBS = LOCATIONS[5:12]
SEGMENTS = (("CONSUMER", 0.5), ("CORPORATE", 0.3), ("HOME_OFFICE", 0.2))

# Category, share of order lines, typical price in paise.
CATEGORIES = (
    ("FOOTWEAR", 0.25, 450_000),
    ("APPAREL", 0.20, 120_000),
    ("GAMES", 0.15, 90_000),
    ("FISHING", 0.10, 800_000),
    ("WATER_SPORTS", 0.10, 400_000),
    ("CAMPING", 0.10, 600_000),
    ("FITNESS", 0.10, 250_000),
)
PRODUCTS_PER_CATEGORY = 50

CANCEL_RATE = 0.04
RETURN_RATE = 0.02
EXCEPTION_RATE_ON_TIME = 0.02
EXCEPTION_RATE_LATE = 0.12
MAX_OVERRUN = 96 * HOUR
MAX_RETURN = 5 * DAY

# A late arrival is 1 to 72 hours behind the event.
MIN_LATE_ARRIVAL = HOUR
MAX_LATE_ARRIVAL = 72 * HOUR

# Days after an order on which one of its events can still arrive.
LOOKBACK_DAYS = 1 + -(
    -(
        max(level.promise_hours for level in SERVICE_LEVELS) * HOUR
        + MAX_OVERRUN
        + MAX_RETURN
        + MAX_LATE_ARRIVAL
    )
    // DAY
)
# Outcomes promised on day D are final once files up to D + this have been read.
SETTLE_DAYS = MAX_LATE_ARRIVAL // DAY
