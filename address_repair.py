# src/code/address_repair.py
"""
Address repair from the US locality reference.

Two fixes, both driven by data/USA_50_States_Name_City_Separated.xlsx and both
applied straight after the address parser, before any grouping:

    rejoin  a city name split across the Address and City columns
            ("...SUITE 200 SAN" | "FRANCISCO CA"  ->  SAN FRANCISCO)
    fill    a blank state where the city names it
            (city LOS ANGELES, state blank  ->  CALIFORNIA)

The reference holds two columns. City is incorporated cities (~5,950, every one
of them in a single state). Name is smaller localities (~89,500, all but a
dozen in a single state). Names that occur in more than one state were removed
from the source, so a hit is unambiguous by construction and a miss means the
name is either ambiguous or absent — the lookup stays silent either way.

City is consulted first. The two disagree on a handful of names, and the
incorporated city is the better answer for company addresses.
"""

from __future__ import annotations

import re
from pathlib import Path

import pandas as pd


LOCALITY_FILE = Path("data/USA_50_States_Name_City_Separated.xlsx")

# Words that begin a compound city name. A rejoin is only attempted when the
# street ends in one of these, which is what keeps MIAMI from reaching for
# MIAMI BEACH.
CITY_PREFIX_WORDS = {
    "SAN", "SANTA", "NEW", "LOS", "LAS", "FORT", "FT", "SAINT", "ST",
    "PORT", "LAKE", "MOUNT", "MT", "NORTH", "SOUTH", "EAST", "WEST",
    "GRAND", "BIG", "LITTLE", "EL", "LA",
}

STATE_CODE_TO_NAME = {
    "AL": "ALABAMA", "AK": "ALASKA", "AZ": "ARIZONA", "AR": "ARKANSAS",
    "CA": "CALIFORNIA", "CO": "COLORADO", "CT": "CONNECTICUT", "DE": "DELAWARE",
    "FL": "FLORIDA", "GA": "GEORGIA", "HI": "HAWAII", "ID": "IDAHO",
    "IL": "ILLINOIS", "IN": "INDIANA", "IA": "IOWA", "KS": "KANSAS",
    "KY": "KENTUCKY", "LA": "LOUISIANA", "ME": "MAINE", "MD": "MARYLAND",
    "MA": "MASSACHUSETTS", "MI": "MICHIGAN", "MN": "MINNESOTA",
    "MS": "MISSISSIPPI", "MO": "MISSOURI", "MT": "MONTANA", "NE": "NEBRASKA",
    "NV": "NEVADA", "NH": "NEW HAMPSHIRE", "NJ": "NEW JERSEY",
    "NM": "NEW MEXICO", "NY": "NEW YORK", "NC": "NORTH CAROLINA",
    "ND": "NORTH DAKOTA", "OH": "OHIO", "OK": "OKLAHOMA", "OR": "OREGON",
    "PA": "PENNSYLVANIA", "RI": "RHODE ISLAND", "SC": "SOUTH CAROLINA",
    "SD": "SOUTH DAKOTA", "TN": "TENNESSEE", "TX": "TEXAS", "UT": "UTAH",
    "VT": "VERMONT", "VA": "VIRGINIA", "WA": "WASHINGTON",
    "WV": "WEST VIRGINIA", "WI": "WISCONSIN", "WY": "WYOMING",
}


def _key(value) -> str:
    if value is None or (isinstance(value, float) and pd.isna(value)):
        return ""
    return re.sub(r"\s+", " ", re.sub(r"[^a-z0-9 ]", "", str(value).lower())).strip()


def load_locality_map(path: Path = LOCALITY_FILE) -> dict:
    """
    Build {city key: STATE NAME} from the reference workbook.

    A name kept by more than one state is dropped rather than guessed at. The
    pipeline runs without the file; the repairs simply never fire.
    """
    if not path.exists():
        print(f"[LOCALITY] {path} not found — address repair disabled.")
        return {}

    try:
        sheets = pd.read_excel(path, sheet_name=None, dtype=object)
    except Exception as e:
        print(f"[LOCALITY] could not read {path} ({e}) — address repair disabled.")
        return {}

    city_states, name_states = {}, {}
    for df in sheets.values():
        if "State Code" not in df.columns:
            continue
        for col, target in (("City", city_states), ("Name", name_states)):
            if col not in df.columns:
                continue
            sub = df[[col, "State Code"]].dropna()
            for value, code in zip(sub[col], sub["State Code"]):
                k = _key(value)
                if k:
                    target.setdefault(k, set()).add(str(code).strip().upper())

    def _unique(d):
        return {
            k: STATE_CODE_TO_NAME[next(iter(v))]
            for k, v in d.items()
            if len(v) == 1 and next(iter(v)) in STATE_CODE_TO_NAME
        }

    cities, names = _unique(city_states), _unique(name_states)
    # Rank matters for the rejoin: an incorporated city outranks a small
    # locality of the same name, so FRANCISCO (a village in Indiana) does not
    # block the join to SAN FRANCISCO.
    merged = {k: (v, 1) for k, v in names.items()}
    merged.update({k: (v, 2) for k, v in cities.items()})
    print(
        f"[LOCALITY] {len(cities):,} cities + {len(names):,} localities "
        f"-> {len(merged):,} usable lookups"
    )
    return merged


def _rejoin_city(street: str, city: str, locality: dict):
    """
    Pull a split city name back together.

    Returns (street, city) with the trailing word moved, or the originals when
    nothing applies. The join only happens when the result is a known locality
    and the city alone is not — so FRANCISCO becomes SAN FRANCISCO, while a city
    that already stands on its own is left alone.
    """
    street_s, city_s = str(street or "").strip(), str(city or "").strip()
    if not street_s or not city_s:
        return street, city

    tokens = street_s.split()
    if len(tokens) < 2 or tokens[-1].upper() not in CITY_PREFIX_WORDS:
        return street, city

    joined = f"{tokens[-1]} {city_s}"
    joined_rank = locality.get(_key(joined), (None, 0))[1]
    alone_rank = locality.get(_key(city_s), (None, 0))[1]
    if joined_rank and joined_rank >= alone_rank:
        return " ".join(tokens[:-1]), joined
    return street, city


def repair_addresses(df: pd.DataFrame, locality: dict, sides=("1", "2")) -> pd.DataFrame:
    """
    Apply both repairs to the parsed address columns of one frame.

    sides names the suffixes to touch: ("1",) for an Entries frame, ("1", "2")
    for a proposition frame.
    """
    if df is None or df.empty or not locality:
        return df

    out = df.copy()
    rejoined = filled = 0

    for side in sides:
        street_c, city_c, state_c = f"Street{side}", f"City{side}", f"State{side}"
        if city_c not in out.columns or state_c not in out.columns:
            continue

        if street_c in out.columns:
            pairs = [
                _rejoin_city(s, c, locality)
                for s, c in zip(out[street_c], out[city_c])
            ]
            new_city = [p[1] for p in pairs]
            rejoined += sum(
                1 for old, new in zip(out[city_c], new_city)
                if _key(old) != _key(new)
            )
            out[street_c] = [p[0] for p in pairs]
            out[city_c] = new_city

        blank_state = out[state_c].fillna("").astype(str).str.strip() == ""
        lookup = out.loc[blank_state, city_c].map(
            lambda v: locality.get(_key(v), ("", 0))[0]
        )
        hits = lookup != ""
        filled += int(hits.sum())
        out.loc[blank_state & hits.reindex(out.index, fill_value=False), state_c] = (
            lookup[hits]
        )

    print(f"[LOCALITY] rejoined {rejoined:,} split city name(s), filled {filled:,} state(s)")
    return out
