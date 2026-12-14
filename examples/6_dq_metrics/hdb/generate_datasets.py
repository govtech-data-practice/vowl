"""Generate synthetic HDB resale datasets for hdb_resale_data_contract.yaml.

Each file is named <rows>_<pass%>.csv, e.g. 5k_65.csv = 5,000 rows where 65% of
rows are fully valid and 35% are "bad" rows.

Design (per the vowl checks generated from the contract):
  * Bad rows fail EVERY row-level conformity check at once, so each of those
    checks has exactly the same pass rate as the file name, and the failures all
    sit in the same rows.
  * Every row (good and bad) passes all completeness and uniqueness checks:
    no nulls, no fully duplicated rows, and street names repeat
    (street_name duplicateValues must be > 0).

Row-level checks that bad rows fail (12 conformity + 1 accuracy):
  month      pattern, maxLength, Month (SQL regex)
  flat_type  invalidValues
  block      maxLength, pattern, AddressBlockHouseNumber (SQL regex)
  street_name AddressStreetName (length > 32)
  storey_range pattern
  floor_area_sqm  floor_area_must_be_less_than_215
  lease_commence_date  Year (SQL regex, value stays an integer)
  remaining_lease  pattern
  resale_price  resale_price_must_not_exceed_2m (accuracy, price > 2M)

Conformity checks that always pass (they cannot fail per row without breaking
other checks): the 11 column_exists checks, the 11 logical type checks,
month minLength and block minLength.

Usage:
    uv run python generate_datasets.py            # writes all four files
    uv run python generate_datasets.py --out-dir data
"""

import argparse
import csv
import random
from pathlib import Path

SEED = 42

DATASETS = [
    # (file name, rows, pass rate)
    ("5k_65.csv", 5_000, 0.65),
    ("10k_75.csv", 10_000, 0.75),
    ("50k_85.csv", 50_000, 0.85),
    ("200k_95.csv", 200_000, 0.95),
]

COLUMNS = [
    "month",
    "town",
    "flat_type",
    "block",
    "street_name",
    "storey_range",
    "floor_area_sqm",
    "flat_model",
    "lease_commence_date",
    "remaining_lease",
    "resale_price",
]

# Town -> realistic street names (all <= 32 characters).
TOWN_STREETS = {
    "ANG MO KIO": ["ANG MO KIO AVE 1", "ANG MO KIO AVE 3", "ANG MO KIO AVE 4", "ANG MO KIO AVE 10"],
    "BEDOK": ["BEDOK NTH AVE 1", "BEDOK NTH RD", "NEW UPP CHANGI RD", "BEDOK RESERVOIR RD"],
    "BISHAN": ["BISHAN ST 12", "BISHAN ST 22", "SIN MING RD"],
    "BUKIT BATOK": ["BT BATOK WEST AVE 6", "BT BATOK ST 21", "BT BATOK EAST AVE 4"],
    "BUKIT MERAH": ["HENDERSON RD", "JLN BUKIT MERAH", "TELOK BLANGAH CRES", "REDHILL CL"],
    "BUKIT PANJANG": ["PETIR RD", "SEGAR RD", "PENDING RD", "FAJAR RD"],
    "CHOA CHU KANG": ["CHOA CHU KANG AVE 4", "KEAT HONG LINK", "TECK WHYE LANE"],
    "CLEMENTI": ["CLEMENTI AVE 4", "CLEMENTI WEST ST 2", "WEST COAST RD"],
    "GEYLANG": ["ALJUNIED CRES", "CIRCUIT RD", "SIMS DR", "EUNOS CRES"],
    "HOUGANG": ["HOUGANG AVE 8", "HOUGANG ST 92", "UPP SERANGOON RD"],
    "JURONG EAST": ["JURONG EAST ST 21", "TEBAN GDNS RD", "TOH GUAN RD"],
    "JURONG WEST": ["JURONG WEST ST 42", "JURONG WEST ST 91", "BOON LAY DR"],
    "KALLANG/WHAMPOA": ["WHAMPOA DR", "BENDEMEER RD", "BOON KENG RD", "JLN BATU"],
    "PASIR RIS": ["PASIR RIS ST 11", "PASIR RIS DR 6", "ELIAS RD"],
    "PUNGGOL": ["PUNGGOL FIELD", "EDGEDALE PLAINS", "SUMANG WALK", "NORTHSHORE DR"],
    "QUEENSTOWN": ["STIRLING RD", "MEI LING ST", "COMMONWEALTH CRES", "DAWSON RD"],
    "SEMBAWANG": ["SEMBAWANG DR", "CANBERRA RD", "MONTREAL DR", "ADMIRALTY LINK"],
    "SENGKANG": ["RIVERVALE DR", "COMPASSVALE RD", "FERNVALE LINK", "ANCHORVALE ST"],
    "SERANGOON": ["SERANGOON AVE 4", "SERANGOON NTH AVE 1", "LOR LEW LIAN"],
    "TAMPINES": ["TAMPINES ST 21", "TAMPINES AVE 9", "TAMPINES ST 81", "SIMEI ST 1"],
    "TOA PAYOH": ["LOR 1 TOA PAYOH", "LOR 8 TOA PAYOH", "TOA PAYOH EAST", "KIM KEAT LINK"],
    "WOODLANDS": ["WOODLANDS ST 13", "WOODLANDS DR 52", "MARSILING DR", "ADMIRALTY DR"],
    "YISHUN": ["YISHUN RING RD", "YISHUN AVE 11", "YISHUN ST 72"],
}
TOWNS = list(TOWN_STREETS)

# flat_type -> (weight, floor area range sqm, price range SGD, flat models)
FLAT_TYPES = {
    "1 ROOM": (1, (28, 33), (150_000, 230_000), ["Improved"]),
    "2 ROOM": (4, (36, 48), (200_000, 380_000), ["Standard", "Improved", "Model A", "2-room"]),
    "3 ROOM": (25, (58, 75), (250_000, 620_000), ["New Generation", "Improved", "Model A", "Simplified"]),
    "4 ROOM": (38, (82, 105), (350_000, 1_100_000), ["Model A", "Premium Apartment", "New Generation", "Simplified"]),
    "5 ROOM": (22, (105, 125), (450_000, 1_450_000), ["Improved", "Premium Apartment", "Model A", "DBSS"]),
    "EXECUTIVE": (9, (130, 160), (600_000, 1_600_000), ["Maisonette", "Apartment", "Premium Apartment"]),
    "MULTI-GENERATION": (1, (160, 170), (750_000, 1_250_000), ["Multi Generation"]),
}
FLAT_TYPE_NAMES = list(FLAT_TYPES)
FLAT_TYPE_WEIGHTS = [FLAT_TYPES[t][0] for t in FLAT_TYPE_NAMES]

# Values outside the contract's flat_type list.
INVALID_FLAT_TYPES = ["6 ROOM", "3-ROOM", "4RM", "PENTHOUSE", "STUDIO", "Executive", "5 ROOMS"]

# Long, unrealistic street names (> 32 characters) for AddressStreetName.
LONG_STREET_SUFFIXES = [
    " EXTENSION NORTH SERVICE ROAD",
    " (OPPOSITE MRT STATION EXIT B)",
    " NEAR THE NEIGHBOURHOOD SHOPPING CENTRE",
    " CARPARK ENTRANCE VIA SIDE GATE",
]

TXN_YEARS = range(2017, 2027)  # transactions from Jan 2017 (dataset description)


def _storey_range(rng: random.Random) -> str:
    low = rng.choice(range(1, 49, 3))  # 01, 04, 07, ...
    return f"{low:02d} TO {low + 2:02d}"


def _remaining_lease(txn_year: int, txn_month: int, lease_year: int) -> str:
    months_left = 99 * 12 - ((txn_year - lease_year) * 12 + (txn_month - 1))
    years, months = divmod(months_left, 12)
    if months == 0:
        return f"{years} years"
    return f"{years} years {months:02d} month{'s' if months > 1 else ''}"


def good_row(rng: random.Random) -> list:
    """A row that passes every check in the contract."""
    town = rng.choice(TOWNS)
    flat_type = rng.choices(FLAT_TYPE_NAMES, weights=FLAT_TYPE_WEIGHTS)[0]
    _, (a_lo, a_hi), (p_lo, p_hi), models = FLAT_TYPES[flat_type]

    txn_year, txn_month = rng.choice(TXN_YEARS), rng.randint(1, 12)
    if txn_year == 2026:
        txn_month = rng.randint(1, 11)
    lease_year = rng.randint(1966, txn_year - 5)  # 5-year minimum occupation period

    block = str(rng.randint(1, 999))
    if rng.random() < 0.2:
        block += rng.choice("ABCD")

    area = rng.randint(a_lo, a_hi) if rng.random() < 0.8 else round(rng.uniform(a_lo, a_hi), 1)
    price = rng.randrange(p_lo, p_hi, 1_000)
    if rng.random() < 0.05:
        price += rng.choice([500, 888])

    return [
        f"{txn_year}-{txn_month:02d}",
        town,
        flat_type,
        block,
        rng.choice(TOWN_STREETS[town]),
        _storey_range(rng),
        area,
        rng.choice(models),
        lease_year,
        _remaining_lease(txn_year, txn_month, lease_year),
        price,
    ]


def bad_row(rng: random.Random) -> list:
    """A row that fails every row-level conformity check, but no completeness
    or uniqueness check (no nulls)."""
    town = rng.choice(TOWNS)
    txn_year, txn_month = rng.choice(TXN_YEARS), rng.randint(1, 12)
    lease_year = rng.randint(1966, txn_year - 5)

    # month: longer than 7 chars and not YYYY-MM (fails pattern, maxLength, Month).
    month = rng.choice(
        [
            f"{txn_year}-{txn_month:02d}-{rng.randint(1, 28):02d}",
            f"{txn_year}/{txn_month:02d}/{rng.randint(1, 28):02d}",
            f"{txn_month:02d}-{txn_year}-01",
            f"{txn_year}-{rng.randint(13, 99)}-XX",
        ]
    )
    # block: > 10 chars with non-alphanumerics (fails maxLength, pattern, AddressBlockHouseNumber).
    block = f"BLK-{rng.randint(1, 999):03d}-{rng.choice(['A', 'B', 'C'])}{rng.randint(10, 99)}#"  # always 12 chars
    # street_name: > 32 chars (fails AddressStreetName).
    street = rng.choice(TOWN_STREETS[town]) + rng.choice(LONG_STREET_SUFFIXES)
    # storey_range: not "NN TO NN".
    low = rng.choice(range(1, 49, 3))
    storey = rng.choice(
        [f"{low}-{low + 2}", f"{low:02d} - {low + 2:02d}", f"{low:02d} to {low + 2:02d}", f"LEVEL {low}"]
    )
    # lease_commence_date: still an integer but not 4 digits (fails Year).
    lease = rng.choice([lease_year * 10 + rng.randint(0, 9), lease_year // 10])
    # remaining_lease: not "NN years NN months".
    years_left = 99 - (txn_year - lease_year)
    remaining = rng.choice(
        [
            f"{years_left} yrs {rng.randint(1, 11)} mths",
            f"{years_left}-{rng.randint(1, 11):02d}",
            f"{years_left}Y {rng.randint(1, 11)}M",
            f"{years_left} YEARS",
        ]
    )

    return [
        month,
        town,
        rng.choice(INVALID_FLAT_TYPES),
        block,
        street,
        storey,
        round(rng.uniform(215, 999), 1),  # fails floor_area < 215
        rng.choice(["Improved", "Model A", "New Generation"]),
        lease,
        remaining,
        rng.randrange(2_000_001, 9_999_999),  # fails resale_price_must_not_exceed_2m
    ]


def generate_file(path: Path, n_rows: int, pass_rate: float, rng: random.Random, *, write: bool = True) -> None:
    n_bad = round(n_rows * (1 - pass_rate))
    is_bad = [True] * n_bad + [False] * (n_rows - n_bad)
    rng.shuffle(is_bad)

    seen: set[tuple] = set()
    rows = []
    for bad in is_bad:
        while True:  # regenerate on the rare exact duplicate (uniqueness check)
            row = bad_row(rng) if bad else good_row(rng)
            key = tuple(row)
            if key not in seen:
                seen.add(key)
                rows.append(row)
                break

    if not write:
        return

    with open(path, "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(COLUMNS)
        writer.writerows(rows)
    print(f"{path}: {n_rows:,} rows, {n_rows - n_bad:,} pass ({pass_rate:.0%}), {n_bad:,} fail conformity")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--out-dir", default=".", help="Directory to write the CSVs to (default: current)")
    parser.add_argument("--missing-only", action="store_true", help="keep existing CSVs")
    args = parser.parse_args()

    out_dir = Path(args.out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    rng = random.Random(SEED)
    missing = [name for name, _, _ in DATASETS if not (out_dir / name).is_file()]
    if args.missing_only and not missing:
        return
    for name, n_rows, pass_rate in DATASETS:
        generate_file(out_dir / name, n_rows, pass_rate, rng, write=not args.missing_only or name in missing)
        if args.missing_only and name == missing[-1]:
            break


if __name__ == "__main__":
    main()
