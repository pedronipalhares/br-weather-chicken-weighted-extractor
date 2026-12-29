# Brazil · Weather chicken weighted

Measure heat exposure in poultry-producing municipalities. Compare anomalies relative to the regional seasonal baseline.

**Climate and water** · Python 3.11 · [Portfolio index](https://github.com/pedronipalhares/br-slaughter-ibge-extractor/tree/portfolio)

> **Download verified** · The live run produced 8 local file(s) and passed the runner’s output checks. This confirms retrieval at test time. It does not establish that every historical period is complete.

## Data and method

**Source** — `apisidra.ibge.gov.br`, `power.larc.nasa.gov`, `raw.githubusercontent.com`

1. [br_weather_chicken_weighted](extractors/br_weather_chicken_weighted.py) → `BR_CHICKEN_BROILER_MUNI_WEIGHTS.csv`, `BR_WEATHER_CHICKEN_MUNI_MONTHLY.csv`, `BR_WEATHER_CHICKEN_WEIGHTED_DAILY.csv` and additional files.

**Implementation guide** — [`_fetch_sidra_category()`](extractors/br_weather_chicken_weighted.py#L141) · [`_load_coords()`](extractors/br_weather_chicken_weighted.py#L163) · [`build_broiler_weights()`](extractors/br_weather_chicken_weighted.py#L222) · [`_fetch_point_daily()`](extractors/br_weather_chicken_weighted.py#L284) · [`collect_municipal_daily()`](extractors/br_weather_chicken_weighted.py#L369) · [`extract()`](extractors/br_weather_chicken_weighted.py#L537) · [`run()`](extractors/br_weather_chicken_weighted.py#L606)

Included reference files are [br_municipios_coords.csv](groupings/br_municipios_coords.csv), [br_chicken_broiler_munis.csv](groupings/br_chicken_broiler_munis.csv). Review these mappings and assumptions when updating the methodology.

## Installation

Use an isolated environment. The commands below use macOS or Linux.

```sh
git clone https://github.com/pedronipalhares/br-weather-chicken-weighted-extractor.git
cd br-weather-chicken-weighted-extractor
python3.11 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
```

## Access and configuration

The code does not require an API key. Access remains subject to the source provider’s terms and availability.

## Run and verify

```sh
python -m unittest -v
python run.py --check
python run.py
```

The tests load the source modules with outbound connections disabled and check local file writes, empty results, path containment and log redaction. The second command prints the [execution plan](source.json) without downloading data. The final command runs the pipeline.

## Outputs

Look under `datasets/`. The runner checks for populated files and reports how many were written during this run. A prior file can remain available when the source has no update. Check observation dates before using it.

| File or pattern | Fields and units |
| --- | --- |
| `BR_CHICKEN_BROILER_MUNI_WEIGHTS.csv` | `ibge_code`, `municipality`, `uf`, `total_heads`, `hens_heads`, `broiler_heads`, `year`, `lat`, `lon`, `selection_reason`, `weight_share` |
| `BR_WEATHER_CHICKEN_MUNI_MONTHLY.csv` | `Date`, `IBGE_Code`, `Municipality`, `SG_UF`, `Year`, `Month`, `Days`, `Temperature_C`, `Temp_Max_C`, `Temp_Min_C`, `Humidity_pct`, `Precipitation_mm`, `THI`, `THI_Max` and 13 more |
| `BR_WEATHER_CHICKEN_WEIGHTED_DAILY.csv` | `Date`, `BroilerHeads`, `Municipalities`, `Temperature_C`, `Temp_Max_C`, `Temp_Min_C`, `Humidity_pct`, `Precipitation_mm`, `THI`, `THI_Max`, `HeatDegreeDays_26C`, `ChickColdDegreeDays_18C`, `HeatStress_Alert`, `HeatStress_Danger` and 2 more |
| `BR_WEATHER_CHICKEN_WEIGHTED_MONTHLY.csv` | `Date`, `Year`, `Month`, `Days`, `Temperature_C`, `Temp_Max_C`, `Temp_Min_C`, `Humidity_pct`, `Precipitation_mm`, `THI`, `THI_Max`, `HeatDegreeDays_26C`, `ChickColdDegreeDays_18C`, `HeatStress_Alert_Share` and 22 more |
| `BR_WEATHER_CHICKEN_WEIGHTED_STATE_ANOMALY.csv` | `Date`, `SG_UF`, `Year`, `Month`, `Temperature_C_Anomaly`, `Temp_Max_C_Anomaly`, `Temp_Min_C_Anomaly`, `THI_Anomaly`, `THI_Max_Anomaly`, `HeatDegreeDays_26C_sum_Anomaly`, `ChickColdDegreeDays_18C_sum_Anomaly`, `Precipitation_mm_sum_Anomaly`, `HeatStress_Alert_Days_Anomaly`, `HeatStress_Danger_Days_Anomaly` and 2 more |
| `BR_WEATHER_CHICKEN_WEIGHTED_STATE_CLIMATOLOGY.csv` | `SG_UF`, `Month`, `Temperature_C_Clim`, `Temp_Max_C_Clim`, `Temp_Min_C_Clim`, `THI_Clim`, `THI_Max_Clim`, `HeatDegreeDays_26C_sum_Clim`, `ChickColdDegreeDays_18C_sum_Clim`, `Precipitation_mm_sum_Clim`, `HeatStress_Alert_Days_Clim`, `HeatStress_Danger_Days_Clim`, `HeatStress_Emergency_Days_Clim`, `NightRecoveryFail_Days_Clim` |
| `BR_WEATHER_CHICKEN_WEIGHTED_STATE_DAILY.csv` | `Date`, `SG_UF`, `State`, `BroilerHeads`, `Municipalities`, `Temperature_C`, `Temp_Max_C`, `Temp_Min_C`, `Humidity_pct`, `Precipitation_mm`, `THI`, `THI_Max`, `HeatDegreeDays_26C`, `ChickColdDegreeDays_18C` and 4 more |
| `BR_WEATHER_CHICKEN_WEIGHTED_STATE_MONTHLY.csv` | `Date`, `SG_UF`, `State`, `Year`, `Month`, `Days`, `Temperature_C`, `Temp_Max_C`, `Temp_Min_C`, `Humidity_pct`, `Precipitation_mm`, `THI`, `THI_Max`, `HeatDegreeDays_26C` and 12 more |

## Inspect a result

Run this from the repository root after a successful refresh.

```python
from pathlib import Path

import pandas as pd

files = sorted(Path("datasets").glob("BR_CHICKEN_BROILER_MUNI_WEIGHTS.csv"))
if not files:
    raise FileNotFoundError("Check the download summary and available products.")
frame = pd.read_csv(files[0], low_memory=False)
print(files[0].name, frame.shape)
print(frame.columns.tolist())
print(frame.tail(5).to_string(index=False))
```

## Troubleshooting and reproducibility

- **Access error** — Check the provider’s availability and your access rights. For HTTP 429, wait before retrying. Keep certificate verification enabled.
- **Empty or changed output** — Compare the source release with the expected fields above. Review the parser before filling gaps or treating missing values as zero.
- **Revision history** — Archive dated copies outside Git and record the retrieval date and source release. Re-running the same query can revise prior periods.

The repository tracks code and declared reference files. Credentials, local inputs, downloaded data, logs and virtual environments stay out of Git. Review the original provider’s terms before sharing derived data.
