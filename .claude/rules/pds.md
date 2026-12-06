---
paths:
  - "R/pds-tracks.R"
  - "R/validate-pds-trips.R"
  - "R/merge-trips.R"
  - "R/model-fishery.R"
---

# PDS and modelling

## Timor has no PDS ingestion code

The workflow calls `coasts::ingest_pds_trips()`,
`coasts::ingest_pds_tracks()` and `coasts::preprocess_pds_tracks()` with
`package = "peskas.timor.data.pipeline"`, exactly as Mozambique, Kenya and
Zanzibar do — none of them carries a line of PDS code either. Everything coasts
needs is in `conf$pds`.

`coasts::preprocess_pds_tracks()` (in `preprocess-pds-data`) writes the spatial
grid summaries that `coasts::summarize_data()` reads for the **coasts portal**
(`grid_summaries`). `peskas.timor.portal.v2` does not use them.

`describe_pds_tracks()` writes per-trip descriptors (`start_end_distance`,
`outliers_proportion`, `timetrace_dispersion`, start/end coordinates) that
`validate_pds_trips()` joins on. coasts has exported the same function since
4.18.0, so Timor's copy is a duplicate still called by `data-pipeline.yaml`;
switching to `coasts::describe_pds_tracks()` is pending a check on real data.

## Device selection is a denylist, on purpose

`conf$pds$exclude_customers` is what `coasts::ingest_pds_trips()` filters by.
Timor's token returns only Timor's trips, so the whole job is dropping the two
non-fishing projects (`Traders`, `FSSP2: Traders` — bicycle journeys). An
**allowlist would silently discard the history of any tracker later
reassigned**, because `pds_devices` records who owns a device *now* while the
trips are historical. coasts requires exactly one of `customers` or
`exclude_customers`.

The other three countries share one token returning six countries' trips, so
they cannot use a denylist; they set `select_by: community`, which keeps a trip
if it *happened* at one of the country's communities. Timor does not need it.

## `merge_trips()`

Matches a landing to a tracked trip on `(landing_date, tracker_imei)`. It is
**not** `coasts::merge_survey_trips()`, which does a different job (it combines
already-matched survey records across regions for the coasts models). Mozambique's
`merge_trips()` is near-identical: the same join key and full join, with its
own I/O; Zanzibar and Kenya carry the same algorithm, so it is an upstreaming
candidate for coasts. It is a **full join**, so its rows are the landings plus the
validated tracker trips minus the actual matches. Its output `all_trips__*.rds`
feeds `format_public_data()` and `model-fishery.R` — changing its schema breaks
the export path.

## `frame_reporting_region()`

The single definition of Timor's twelve published reporting regions from the
frame's `geo`: Atauro by `gaul_2_name` (a GAUL sub-district of Dili that Timor
reports separately), then `Lautém` / `Liquiçá` / `Oecussi` recoded to the
published spellings (`region_to_gaul`, read both ways by `gaul_region_name()`
and `region_gaul_name()`). Explicit names, **not** an accent strip —
`iconv(x, "UTF-8", "ASCII//TRANSLIT")` yields `Laut'em` / `Liquic'a` on macOS
and matches nothing.

## Dashboard estimates come from the model, not the GPS tracker method

`coasts::generate_fleet_analysis()` does not run for Timor. It raises catch
with the boats tracked in the same month, and Timor has too few trackers for
that: checked on 2026-12-04, all 2,280 post-months were empty, and no census
boats matched its posts. `export_dashboard_estimates()` (`model-fishery.R`)
writes the same `timor-aggregated` file instead, from
`estimate_fishery_indicators()`'s municipal model, keyed by GAUL name
(`region_gaul_name()`); the dashboard summaries come per municipality to match
(`surveys.summaries.dashboard_districts`, coasts >= 4.30.0). The dashboard
still labels these GPS tracker estimates, as the model's trips per boat come
from the trackers' past activity. There is no FAO ARTFISH estimate.

The file holds `district_totals`, in the columns coasts' method writes
(`gaul_2_name`, `date_month`, `estimated_total_trips`,
`estimated_total_catch_kg`, `estimated_total_revenue`, `sampling_rate`):
`coasts::export_portal()` reads those, so a change on either side breaks the
other. Beside it, an empty `fleet_estimates` (`gaul_2_name`, `date_month`,
`sample_total_trips`, `sample_boats_tracked`) tells
`coasts::export_collection_stats()` that no tracker trip is placed in a
municipality; without it that step stops.
