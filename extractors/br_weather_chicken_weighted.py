"""Broiler-production-weighted daily weather and heat-stress series for Brazil.

Mirrors `br_weather_pop_weighted.py`, but the weighting universe is the
municipalities that actually raise broilers rather than the 27 state capitals.
This matters: Brazil's poultry belt sits in the interior (Toledo, Cascavel,
Dois Vizinhos, Rio Verde), not in the capitals, so a capital-based temperature
series is close to uninformative about what the flock experienced.

Weights come from IBGE SIDRA table 3939 (PPM, "Efetivo dos rebanhos"),
variable 105, classification c79:

    broiler proxy = "Galinaceos - total" (32796) - "Galinaceos - galinhas" (32793)

"Galinhas" are hens (layers + breeders), so subtracting them strips out the
egg-laying towns (Bastos-SP, Santa Maria de Jetiba-ES, Sao Bento do Una-PE)
that dominate the headline galinaceos ranking but have little to do with
broiler grow-out mortality.

Weather comes from NASA POWER daily point data. Heat stress for broilers is
driven by the temperature-humidity index and by whether birds get overnight
relief, not by the daily mean temperature, so we carry humidity through and
derive THI-based exposure metrics.
"""

import io
import os
import sys
import time
import logging
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta
from pathlib import Path
from typing import Dict, List, Optional, Tuple

import numpy as np
import pandas as pd
import requests as rq

sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from import_utils import ensure_datasets_dir, save_dataset  # noqa: E402

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from offline_io import track_run, record_series  # noqa: E402

OFFLINE_ENABLED = True

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

GROUPINGS_DIR = Path(__file__).resolve().parent.parent / "groupings"
COORDS_FILE = GROUPINGS_DIR / "br_municipios_coords.csv"
COORDS_URL = (
    "https://raw.githubusercontent.com/kelvins/municipios-brasileiros"
    "/main/csv/municipios.csv"
)
WEIGHTS_FALLBACK_FILE = GROUPINGS_DIR / "br_chicken_broiler_munis.csv"

# --- SIDRA -----------------------------------------------------------------
SIDRA_TABLE = "3939"
SIDRA_VARIABLE = "105"           # Efetivo dos rebanhos (Cabecas)
SIDRA_CAT_TOTAL = "32796"        # Galinaceos - total
SIDRA_CAT_HENS = "32793"         # Galinaceos - galinhas
SIDRA_YEARS_TO_TRY = ["2024", "2023", "2022"]

# --- Municipality selection -------------------------------------------------
TOP_N_NATIONAL = 200   # ~50% of the national broiler flock
TOP_N_PER_UF = 5       # guarantees every producing state is represented

# --- Broiler thermal biology ------------------------------------------------
# Temperature-humidity index for poultry (Tao & Xin style):
#     THI = Tdb - (0.31 - 0.0031 * RH) * (Tdb - 14.4)
# Conventional broiler thresholds on this index:
THI_ALERT = 27.8
THI_DANGER = 28.9
THI_EMERGENCY = 30.0

# Market-age broilers sit in a thermoneutral zone around 18-24C. Heat load
# accumulates above ~26C, and birds need a cool night to shed it: when the
# daily minimum stays at or above ~24C there is no overnight recovery and
# mortality compounds across consecutive days.
HEAT_BASE_C = 26.0
NIGHT_RECOVERY_FAIL_C = 24.0
# Day-old chicks are brooded at 32-34C and die of chilling, not heat, so the
# cold tail is a real mortality channel and is tracked separately.
CHICK_COLD_BASE_C = 18.0

START_DATE = datetime(2010, 1, 1)
MAX_WORKERS = 6

NASA_POWER_URL = "https://power.larc.nasa.gov/api/temporal/daily/point"
NASA_PARAMS = "T2M,T2M_MAX,T2M_MIN,RH2M,PRECTOTCORR"

UF_NAMES: Dict[str, str] = {
    "AC": "Acre", "AL": "Alagoas", "AM": "Amazonas", "AP": "Amapa",
    "BA": "Bahia", "CE": "Ceara", "DF": "Distrito Federal",
    "ES": "Espirito Santo", "GO": "Goias", "MA": "Maranhao",
    "MG": "Minas Gerais", "MS": "Mato Grosso do Sul", "MT": "Mato Grosso",
    "PA": "Para", "PB": "Paraiba", "PE": "Pernambuco", "PI": "Piaui",
    "PR": "Parana", "RJ": "Rio de Janeiro", "RN": "Rio Grande do Norte",
    "RO": "Rondonia", "RR": "Roraima", "RS": "Rio Grande do Sul",
    "SC": "Santa Catarina", "SE": "Sergipe", "SP": "Sao Paulo",
    "TO": "Tocantins",
}

# Output filenames
F_MUNI_WEIGHTS = "BR_CHICKEN_BROILER_MUNI_WEIGHTS.csv"
F_MUNI_MONTHLY = "BR_WEATHER_CHICKEN_MUNI_MONTHLY.csv"
F_STATE_DAILY = "BR_WEATHER_CHICKEN_WEIGHTED_STATE_DAILY.csv"
F_NAT_DAILY = "BR_WEATHER_CHICKEN_WEIGHTED_DAILY.csv"
F_STATE_MONTHLY = "BR_WEATHER_CHICKEN_WEIGHTED_STATE_MONTHLY.csv"
F_STATE_CLIM = "BR_WEATHER_CHICKEN_WEIGHTED_STATE_CLIMATOLOGY.csv"
F_STATE_ANOM = "BR_WEATHER_CHICKEN_WEIGHTED_STATE_ANOMALY.csv"
F_NAT_MONTHLY = "BR_WEATHER_CHICKEN_WEIGHTED_MONTHLY.csv"

# Continuous metrics carried through every aggregation level.
WEATHER_METRICS = [
    "Temperature_C", "Temp_Max_C", "Temp_Min_C", "Humidity_pct",
    "Precipitation_mm", "THI", "THI_Max",
    "HeatDegreeDays_26C", "ChickColdDegreeDays_18C",
]
# Exposure flags. Weighted-averaging a 0/1 flag by broiler headcount yields the
# share of the flock exposed that day, which is the number worth reading.
EXPOSURE_FLAGS = [
    "HeatStress_Alert", "HeatStress_Danger", "HeatStress_Emergency",
    "NightRecoveryFail",
]
ALL_METRICS = WEATHER_METRICS + EXPOSURE_FLAGS


# ---------------------------------------------------------------------------
# Weights: SIDRA municipal broiler proxy
# ---------------------------------------------------------------------------

def _sidra_url(category: str, year: str) -> str:
    return (
        f"https://apisidra.ibge.gov.br/values/t/{SIDRA_TABLE}/n6/all"
        f"/v/{SIDRA_VARIABLE}/p/{year}/c79/{category}"
    )


def _fetch_sidra_category(category: str, year: str) -> pd.DataFrame:
    """Return DataFrame [ibge_code, municipality, uf, heads] for one category."""
    url = _sidra_url(category, year)
    resp = rq.get(url, timeout=180)
    resp.raise_for_status()
    raw = pd.read_json(io.StringIO(resp.text), dtype=str)
    # Row 0 is SIDRA's field-label dictionary, not data.
    raw = raw.iloc[1:]

    out = pd.DataFrame({
        "ibge_code": raw["D1C"].astype(str).str.strip(),
        "name_uf": raw["D1N"].astype(str).str.strip(),
        "heads": pd.to_numeric(raw["V"], errors="coerce"),
    })
    # Suppressed values arrive as "-" or "..." and become NaN above.
    out = out.dropna(subset=["heads"])
    split = out["name_uf"].str.rsplit(" - ", n=1, expand=True)
    out["municipality"] = split[0].str.strip()
    out["uf"] = split[1].str.strip() if split.shape[1] > 1 else pd.NA
    return out[["ibge_code", "municipality", "uf", "heads"]]


def _load_coords() -> pd.DataFrame:
    """Municipality seat coordinates, keyed by 7-digit IBGE code.

    Reads the local cache first, then falls back to the public reference CSV.
    `groupings/` is gitignored, so the cache does not travel with the repo and
    the extractor has to be able to rebuild it on a fresh machine. IBGE's
    /localidades API carries hierarchy but no coordinates, hence the external
    source.
    """
    if COORDS_FILE.exists():
        coords = pd.read_csv(COORDS_FILE, dtype={"ibge_code": str})
        coords["ibge_code"] = coords["ibge_code"].astype(str).str.strip()
        out = coords[["ibge_code", "lat", "lon"]].dropna()
        if not out.empty:
            return out
        logger.warning(f"Coordinate cache {COORDS_FILE} is empty; refetching")

    logger.info(f"Fetching municipality coordinates from {COORDS_URL}")
    resp = rq.get(COORDS_URL, timeout=120)
    resp.raise_for_status()
    raw = pd.read_csv(io.StringIO(resp.text), dtype={"codigo_ibge": str})
    out = raw.rename(columns={
        "codigo_ibge": "ibge_code", "nome": "municipality",
        "latitude": "lat", "longitude": "lon",
    })
    out["ibge_code"] = out["ibge_code"].astype(str).str.strip()
    out = out[["ibge_code", "municipality", "lat", "lon"]].dropna(
        subset=["ibge_code", "lat", "lon"])
    try:
        COORDS_FILE.parent.mkdir(parents=True, exist_ok=True)
        out.to_csv(COORDS_FILE, index=False)
        logger.info(f"Cached {len(out):,} municipality coordinates to {COORDS_FILE}")
    except Exception as e:
        logger.warning(f"Could not cache coordinates: {e}")
    return out[["ibge_code", "lat", "lon"]]


def _select_municipalities(df: pd.DataFrame) -> pd.DataFrame:
    """Top N nationally, unioned with the top few of every state.

    The national top-200 alone leaves smaller producing states unrepresented,
    which would make their state-level series empty on the dashboard.
    """
    df = df.sort_values("broiler_heads", ascending=False).reset_index(drop=True)
    top_nat = set(df.head(TOP_N_NATIONAL)["ibge_code"])
    top_uf = set(
        df[df["broiler_heads"] > 0]
        .groupby("uf", group_keys=False)
        .head(TOP_N_PER_UF)["ibge_code"]
    )
    keep = top_nat | top_uf
    sel = df[df["ibge_code"].isin(keep)].copy()
    sel["selection_reason"] = np.where(
        sel["ibge_code"].isin(top_nat) & sel["ibge_code"].isin(top_uf), "both",
        np.where(sel["ibge_code"].isin(top_nat), "top200", "top5_uf"),
    )
    return sel.sort_values("broiler_heads", ascending=False).reset_index(drop=True)


def build_broiler_weights() -> pd.DataFrame:
    """Municipal broiler-proxy weights with coordinates.

    Refreshes from SIDRA each run (PPM is annual, so this only actually moves
    once a year) and falls back to the bundled snapshot if the API is down.
    """
    coords = _load_coords()

    for year in SIDRA_YEARS_TO_TRY:
        try:
            logger.info(f"Fetching SIDRA {SIDRA_TABLE} municipal galinaceos for {year}")
            total = _fetch_sidra_category(SIDRA_CAT_TOTAL, year)
            hens = _fetch_sidra_category(SIDRA_CAT_HENS, year)
        except Exception as e:
            logger.warning(f"SIDRA fetch failed for {year}: {e}")
            continue

        if total.empty:
            logger.warning(f"SIDRA returned no municipal rows for {year}")
            continue

        merged = total.merge(
            hens[["ibge_code", "heads"]].rename(columns={"heads": "hens_heads"}),
            on="ibge_code", how="left",
        )
        merged = merged.rename(columns={"heads": "total_heads"})
        merged["hens_heads"] = merged["hens_heads"].fillna(0)
        merged["broiler_heads"] = (
            merged["total_heads"] - merged["hens_heads"]
        ).clip(lower=0)
        merged["year"] = int(year)

        merged = merged.merge(coords, on="ibge_code", how="inner")
        merged = merged[merged["broiler_heads"] > 0]
        if merged.empty:
            logger.warning(f"No municipalities left after join for {year}")
            continue

        sel = _select_municipalities(merged)
        sel["weight_share"] = sel["broiler_heads"] / sel["broiler_heads"].sum()
        national = merged["broiler_heads"].sum()
        logger.info(
            f"Selected {len(sel)} municipalities across {sel['uf'].nunique()} UFs, "
            f"covering {sel['broiler_heads'].sum() / national:.1%} of the "
            f"national broiler proxy ({national:,.0f} head, {year})"
        )
        return sel

    if WEIGHTS_FALLBACK_FILE.exists():
        logger.warning("SIDRA unavailable; using bundled weights snapshot")
        sel = pd.read_csv(WEIGHTS_FALLBACK_FILE, dtype={"ibge_code": str})
        if "weight_share" not in sel.columns:
            sel["weight_share"] = sel["broiler_heads"] / sel["broiler_heads"].sum()
        return sel

    raise RuntimeError("Could not build broiler weights: SIDRA failed and no fallback file")


# ---------------------------------------------------------------------------
# Weather: NASA POWER
# ---------------------------------------------------------------------------

def _fetch_point_daily(lat: float, lon: float, start: str, end: str) -> pd.DataFrame:
    params = {
        "parameters": NASA_PARAMS,
        "community": "AG",
        "longitude": lon,
        "latitude": lat,
        "start": start,
        "end": end,
        "format": "JSON",
    }
    last_err: Optional[Exception] = None
    for attempt in range(4):
        try:
            resp = rq.get(NASA_POWER_URL, params=params, timeout=120)
            if resp.status_code != 200:
                raise ValueError(f"HTTP {resp.status_code}: {resp.text[:200]}")
            param = resp.json().get("properties", {}).get("parameter", {})
            if not param:
                raise ValueError("Missing 'parameter' in NASA POWER response")

            frames = []
            colmap = {
                "T2M": "Temperature_C",
                "T2M_MAX": "Temp_Max_C",
                "T2M_MIN": "Temp_Min_C",
                "RH2M": "Humidity_pct",
                "PRECTOTCORR": "Precipitation_mm",
            }
            for src, dest in colmap.items():
                series = param.get(src, {})
                frames.append(pd.DataFrame({
                    "Date": pd.to_datetime(pd.Series(list(series.keys())), format="%Y%m%d"),
                    dest: pd.to_numeric(pd.Series(list(series.values())), errors="coerce"),
                }))
            df = frames[0]
            for f in frames[1:]:
                df = df.merge(f, on="Date", how="outer")

            # NASA POWER encodes missing data as -999.
            for col in colmap.values():
                df.loc[df[col] <= -900, col] = np.nan
            df.loc[df["Precipitation_mm"] < 0, "Precipitation_mm"] = np.nan
            df.loc[(df["Humidity_pct"] < 0) | (df["Humidity_pct"] > 100), "Humidity_pct"] = np.nan
            return df.sort_values("Date").reset_index(drop=True)
        except Exception as e:
            last_err = e
            time.sleep(2 ** attempt)
    raise RuntimeError(f"NASA POWER failed after 4 attempts: {last_err}")


def _thi(temp_c: pd.Series, rh_pct: pd.Series) -> pd.Series:
    """Poultry temperature-humidity index.

    THI = T - (0.31 - 0.0031 * RH) * (T - 14.4)

    Humid air blocks evaporative cooling, so the same dry-bulb temperature is
    more dangerous at high RH -- which is why raw temperature understates heat
    load in the humid South and Southeast.
    """
    return temp_c - (0.31 - 0.0031 * rh_pct) * (temp_c - 14.4)


def _derive_stress_metrics(df: pd.DataFrame) -> pd.DataFrame:
    d = df.copy()
    d["THI"] = _thi(d["Temperature_C"], d["Humidity_pct"])
    # THI_Max pairs the daily maximum temperature with the daily mean humidity.
    # RH usually dips at the temperature peak, so this slightly overstates the
    # afternoon index; it is a consistent upper bound, used only for thresholds.
    d["THI_Max"] = _thi(d["Temp_Max_C"], d["Humidity_pct"])

    d["HeatDegreeDays_26C"] = (d["Temp_Max_C"] - HEAT_BASE_C).clip(lower=0)
    d["ChickColdDegreeDays_18C"] = (CHICK_COLD_BASE_C - d["Temp_Min_C"]).clip(lower=0)

    d["HeatStress_Alert"] = (d["THI_Max"] >= THI_ALERT).astype(float)
    d["HeatStress_Danger"] = (d["THI_Max"] >= THI_DANGER).astype(float)
    d["HeatStress_Emergency"] = (d["THI_Max"] >= THI_EMERGENCY).astype(float)
    d["NightRecoveryFail"] = (d["Temp_Min_C"] >= NIGHT_RECOVERY_FAIL_C).astype(float)

    # A flag derived from a missing temperature must stay missing, not read 0.
    d.loc[d["THI_Max"].isna(), ["HeatStress_Alert", "HeatStress_Danger",
                                "HeatStress_Emergency"]] = np.nan
    d.loc[d["Temp_Min_C"].isna(), "NightRecoveryFail"] = np.nan
    return d


def collect_municipal_daily(weights: pd.DataFrame, start: str, end: str) -> pd.DataFrame:
    """Fetch daily weather for every selected municipality, in parallel."""
    records: List[pd.DataFrame] = []
    failures: List[str] = []

    def _one(row) -> Tuple[str, Optional[pd.DataFrame], Optional[str]]:
        try:
            df = _fetch_point_daily(float(row.lat), float(row.lon), start, end)
            df["ibge_code"] = row.ibge_code
            df["Municipality"] = row.municipality
            df["SG_UF"] = row.uf
            df["BroilerHeads"] = float(row.broiler_heads)
            return row.ibge_code, df, None
        except Exception as e:
            return row.ibge_code, None, str(e)

    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as pool:
        futures = [pool.submit(_one, row) for row in weights.itertuples(index=False)]
        for i, fut in enumerate(as_completed(futures), start=1):
            code, df, err = fut.result()
            if df is not None:
                records.append(df)
            else:
                failures.append(code)
                logger.warning(f"Municipality {code} failed: {err}")
            if i % 25 == 0:
                logger.info(f"Fetched {i}/{len(futures)} municipalities")

    if not records:
        raise RuntimeError("No municipal weather data retrieved")
    if failures:
        logger.warning(
            f"{len(failures)}/{len(weights)} municipalities failed and are "
            f"excluded from weighting: {failures[:10]}"
        )

    out = pd.concat(records, ignore_index=True)
    out["State"] = out["SG_UF"].map(UF_NAMES).fillna(out["SG_UF"])
    return _derive_stress_metrics(out)


# ---------------------------------------------------------------------------
# Weighted aggregation
# ---------------------------------------------------------------------------

def _weighted_groupby(df: pd.DataFrame, keys: List[str], cols: List[str],
                      weight_col: str) -> pd.DataFrame:
    """Weighted mean of `cols` within `keys`, vectorised.

    Each column re-normalises over its own non-missing weight mass, so one
    municipality with a gap in humidity does not distort the temperature mean
    for that day.
    """
    d = df.copy()
    num_cols, den_cols = [], []
    for c in cols:
        n, dn = f"__num_{c}", f"__den_{c}"
        d[n] = d[c] * d[weight_col]
        d[dn] = d[weight_col].where(d[c].notna())
        num_cols.append(n)
        den_cols.append(dn)

    agg = d.groupby(keys, as_index=False, sort=True).agg(
        **{c: (c, "sum") for c in num_cols + den_cols},
        BroilerHeads=(weight_col, "sum"),
        Municipalities=("ibge_code", "nunique"),
    )
    for c in cols:
        den = agg[f"__den_{c}"]
        agg[c] = np.where(den > 0, agg[f"__num_{c}"] / den, np.nan)
    return agg.drop(columns=num_cols + den_cols)


def aggregate_state_daily(muni: pd.DataFrame) -> pd.DataFrame:
    g = _weighted_groupby(muni, ["Date", "SG_UF"], ALL_METRICS, "BroilerHeads")
    g["State"] = g["SG_UF"].map(UF_NAMES).fillna(g["SG_UF"])
    return g[["Date", "SG_UF", "State", "BroilerHeads", "Municipalities"] + ALL_METRICS]


def aggregate_national_daily(muni: pd.DataFrame) -> pd.DataFrame:
    g = _weighted_groupby(muni, ["Date"], ALL_METRICS, "BroilerHeads")
    return g[["Date", "BroilerHeads", "Municipalities"] + ALL_METRICS]


def _to_monthly(df: pd.DataFrame, keys: List[str]) -> pd.DataFrame:
    """Daily -> monthly. Means for levels, sums for exposure counts."""
    d = df.copy()
    d["Date"] = pd.to_datetime(d["Date"])
    d["Year"] = d["Date"].dt.year
    d["Month"] = d["Date"].dt.month

    agg = {m: (m, "mean") for m in WEATHER_METRICS}
    # Monthly mean of a daily flag = share of days; multiplied by days below it
    # becomes a day count, which is the more legible unit for exposure.
    for f in EXPOSURE_FLAGS:
        agg[f"{f}_Share"] = (f, "mean")
    agg["Days"] = ("Date", "count")
    agg["Precipitation_mm_sum"] = ("Precipitation_mm", "sum")
    agg["HeatDegreeDays_26C_sum"] = ("HeatDegreeDays_26C", "sum")
    agg["ChickColdDegreeDays_18C_sum"] = ("ChickColdDegreeDays_18C", "sum")

    g = d.groupby(keys + ["Year", "Month"], as_index=False).agg(**agg)
    for f in EXPOSURE_FLAGS:
        g[f"{f}_Days"] = g[f"{f}_Share"] * g["Days"]
    g["Date"] = pd.to_datetime({"year": g["Year"], "month": g["Month"], "day": 1})
    front = ["Date"] + keys + ["Year", "Month", "Days"]
    return g[front + [c for c in g.columns if c not in front]]


# Metrics that get a climatology and an anomaly.
ANOMALY_METRICS = [
    "Temperature_C", "Temp_Max_C", "Temp_Min_C", "THI", "THI_Max",
    "HeatDegreeDays_26C_sum", "ChickColdDegreeDays_18C_sum",
    "Precipitation_mm_sum",
] + [f"{f}_Days" for f in EXPOSURE_FLAGS]


def build_climatology(monthly: pd.DataFrame, keys: List[str]) -> pd.DataFrame:
    """Per-(unit, calendar-month) mean over the full sample.

    Deliberately unlike `br_weather_pop_weighted.py`, which drops strong
    El Nino years from its baseline: here the heat events themselves are the
    object of study, so excluding the hottest years would define away the
    signal the mortality model is meant to detect.
    """
    present = [m for m in ANOMALY_METRICS if m in monthly.columns]
    clim = (
        monthly.groupby(keys + ["Month"], as_index=False)[present]
        .mean()
        .rename(columns={m: f"{m}_Clim" for m in present})
    )
    return clim


def build_anomaly(monthly: pd.DataFrame, clim: pd.DataFrame, keys: List[str]) -> pd.DataFrame:
    present = [m for m in ANOMALY_METRICS if m in monthly.columns]
    m = monthly.merge(clim, on=keys + ["Month"], how="left")
    for metric in present:
        m[f"{metric}_Anomaly"] = m[metric] - m[f"{metric}_Clim"]
    cols = ["Date"] + keys + ["Year", "Month"] + [f"{x}_Anomaly" for x in present]
    return m[cols]


# ---------------------------------------------------------------------------
# Orchestration
# ---------------------------------------------------------------------------

def _round_for_storage(df: pd.DataFrame) -> pd.DataFrame:
    """Trim float precision before writing.

    Weighted means carry 15 significant digits that are pure noise below the
    instrument's resolution, and they defeat parquet compression -- unrounded,
    the state daily file is ~20x larger than the equivalent pop-weighted one.
    """
    d = df.copy()
    for col in d.columns:
        if not pd.api.types.is_float_dtype(d[col]):
            continue
        if col in ("BroilerHeads",):
            continue
        # Exposure shares live in 0-1 and need more places than temperatures.
        share_like = any(k in col for k in ("Share", "HeatStress", "NightRecovery"))
        d[col] = d[col].round(5 if share_like else 3)
    if "BroilerHeads" in d.columns:
        d["BroilerHeads"] = d["BroilerHeads"].round(0)
    return d


def extract() -> Dict[str, pd.DataFrame]:
    ensure_datasets_dir()

    weights = build_broiler_weights()
    start = START_DATE.strftime("%Y%m%d")
    end = (datetime.utcnow().date() - timedelta(days=1)).strftime("%Y%m%d")
    logger.info(f"Collecting NASA POWER daily data {start} to {end} "
                f"for {len(weights)} municipalities")

    muni = collect_municipal_daily(weights, start, end)

    state_daily = aggregate_state_daily(muni)
    nat_daily = aggregate_national_daily(muni)

    muni_monthly = _to_monthly(
        muni.rename(columns={"ibge_code": "IBGE_Code"}),
        ["IBGE_Code", "Municipality", "SG_UF"],
    )
    state_monthly = _to_monthly(state_daily, ["SG_UF", "State"])
    nat_monthly = _to_monthly(nat_daily, [])

    state_clim = build_climatology(state_monthly, ["SG_UF"])
    state_anom = build_anomaly(state_monthly, state_clim, ["SG_UF"])
    nat_clim = build_climatology(nat_monthly, [])
    nat_anom = build_anomaly(nat_monthly, nat_clim, [])

    # The national monthly file is what the mortality model consumes, so ship
    # levels and anomalies together in one frame.
    nat_monthly_full = nat_monthly.merge(
        nat_anom.drop(columns=["Year", "Month"]), on="Date", how="left"
    )

    weights_out = weights[[
        "ibge_code", "municipality", "uf", "total_heads", "hens_heads",
        "broiler_heads", "year", "lat", "lon", "selection_reason", "weight_share",
    ]] if "total_heads" in weights.columns else weights

    outputs = {
        F_MUNI_WEIGHTS: weights_out,
        F_MUNI_MONTHLY: muni_monthly,
        F_STATE_DAILY: state_daily,
        F_NAT_DAILY: nat_daily,
        F_STATE_MONTHLY: state_monthly,
        F_STATE_CLIM: state_clim,
        F_STATE_ANOM: state_anom,
        F_NAT_MONTHLY: nat_monthly_full,
    }
    outputs = {k: _round_for_storage(v) for k, v in outputs.items()}
    for filename, frame in outputs.items():
        save_dataset(frame, filename, index=False, encoding="utf-8-sig")
        logger.info(f"Saved {filename} ({len(frame):,} rows)")

    logger.info(
        f"Done. {muni['ibge_code'].nunique()} municipalities, "
        f"{muni['Date'].min().date()} to {muni['Date'].max().date()}"
    )
    return outputs


def _melt(df: pd.DataFrame, id_vars: List[str], metrics: List[str],
          dim_builder) -> pd.DataFrame:
    present = [m for m in metrics if m in df.columns]
    long = df.melt(id_vars=id_vars, value_vars=present,
                   var_name="metric", value_name="value").dropna(subset=["value"])
    long["date"] = pd.to_datetime(long["Date"]).dt.date
    long["dims"] = long.apply(dim_builder, axis=1)
    return long[["date", "value", "dims"]]


def run():
    with track_run("br_weather_chicken_weighted") as stats:
        outputs = extract()

        nat_daily = outputs[F_NAT_DAILY]
        state_daily = outputs[F_STATE_DAILY]
        nat_monthly = outputs[F_NAT_MONTHLY]

        pushes = [
            ("BR_WEATHER_CHICKEN_WEIGHTED_DAILY",
             _melt(nat_daily, ["Date"], ALL_METRICS,
                   lambda r: {"metric": r["metric"]})),
            ("BR_WEATHER_CHICKEN_WEIGHTED_STATE_DAILY",
             _melt(state_daily, ["Date", "SG_UF"], ALL_METRICS,
                   lambda r: {"state": r["SG_UF"], "metric": r["metric"]})),
            ("BR_WEATHER_CHICKEN_WEIGHTED_MONTHLY",
             _melt(nat_monthly, ["Date"],
                   [c for c in nat_monthly.columns
                    if c not in ("Date", "Year", "Month", "Days")],
                   lambda r: {"metric": r["metric"]})),
        ]
        for series_id, frame in pushes:
            res = record_series(frame, series_id=series_id, run_id=stats["run_id"])
            stats["rows_written"] += res.rows_written
            stats["rows_added"] += res.rows_added
            stats["rows_revised"] += res.rows_revised
            logger.info(f"Offline: {series_id} {res.rows_written}rw")

        return outputs


def main():
    run()


if __name__ == "__main__":
    main()
