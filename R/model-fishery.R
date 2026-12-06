#' Timor's reporting region for a frame `geo` row
#'
#' Eleven of the twelve published regions are GAUL level-1 districts; Atauro is
#' a level-2 sub-district of Dili that Timor reports separately. Three district
#' names also carry diacritics the published vocabulary does not.
#'
#' @param geo A frame `geo` table from [get_assets()].
#' @return `geo` with a `reporting_region` column.
#' @keywords helper
#' @noRd
frame_reporting_region <- function(geo) {
  dplyr::mutate(
    geo,
    reporting_region = dplyr::case_when(
      # Atauro is a gaul_2 of Dili, but a reporting region of its own here
      .data$gaul_2_name == "Atauro" ~ "Atauro",
      TRUE ~ gaul_region_name(.data$gaul_1_name)
    )
  )
}

# The GAUL level 1 name of each reporting region published without diacritics.
region_to_gaul <- c(
  Liquica = "Liqui\u00E7\u00E1",
  Lautem = "Laut\u00E9m",
  Oecusse = "Oecussi"
)

region_gaul_name <- function(region) {
  dplyr::coalesce(unname(region_to_gaul[region]), region)
}

gaul_region_name <- function(gaul) {
  gaul_to_region <- stats::setNames(names(region_to_gaul), region_to_gaul)
  dplyr::coalesce(unname(gaul_to_region[gaul]), gaul)
}

#' Export Timor's catch estimates for the dashboard
#'
#' Writes the estimates `coasts::export_portal()` joins to the dashboard's
#' summaries (`surveys.aggregated`): one row per municipality and month from
#' this pipeline's model ([estimate_fishery_indicators()]), keyed by GAUL name,
#' in the columns of coasts' GPS tracker method. See `.claude/rules/pds.md` for
#' why the model and not that method.
#'
#' @inheritParams export_api_raw
#' @return no outputs. This function is used for its side effects.
#' @keywords workflow export
#' @export
export_dashboard_estimates <- function(log_threshold = logger::DEBUG) {
  logger::log_threshold(log_threshold)
  conf <- read_config()

  estimates <- dashboard_estimates(get_models(conf)$municipal)
  # No tracker trips placed in any municipality, for coasts' collection stats.
  fleet <- dplyr::tibble(
    gaul_2_name = character(),
    date_month = lubridate::as_datetime(character()),
    sample_total_trips = integer(),
    sample_boats_tracked = integer()
  )
  filename <- add_version(
    conf$surveys$aggregated$file_prefix,
    extension = "rds"
  )
  readr::write_rds(
    list(district_totals = estimates, fleet_estimates = fleet),
    filename
  )
  logger::log_info("Uploading {filename} to cloud storage")
  coasts::upload_cloud_file(
    file = filename,
    provider = conf$storage$google$key,
    options = conf$storage$google$options
  )
  file.remove(filename)
  invisible(NULL)
}

# The model's estimates in the columns coasts' GPS tracker method writes
# (`district_totals`), keyed by GAUL name and UTC month, as export_portal() joins.
dashboard_estimates <- function(municipal) {
  municipal_estimates(municipal) |>
    dplyr::transmute(
      gaul_2_name = region_gaul_name(.data$reporting_region),
      date_month = lubridate::as_datetime(.data$month),
      estimated_total_trips = .data$estimated_fishing_trips,
      estimated_total_catch_kg = .data$estimated_catch_tn * 1000,
      estimated_total_revenue = .data$estimated_revenue,
      sampling_rate = NA_real_
    )
}

# Registered boats per reporting region, from the Airtable frame census
# (`frame_units`, one row per region), which the coasts portal raises with too.
#
# This is the raising factor for every published estimate: `run_estimations()`
# computes `catch = landing_catch * n_landings_per_boat * n_boats`.
get_registered_boats <- function(conf) {
  frame_snapshot(conf)$frame_units %>%
    dplyr::filter(.data$country == "Timor-Leste", !is.na(.data$n_boats)) %>%
    frame_reporting_region() %>%
    dplyr::transmute(
      .data$reporting_region,
      n_boats = as.integer(.data$n_boats)
    )
}

#' Estimate fisheries indicators
#'
#' Uses the trip data to estimate various fisheries statistics.
#'
#' The parameters needed in `conf.yml` are:
#'
#' ```
#' models:
#'   file_prefix:
#' storage:
#'   storage_name:
#'     key:
#'     options:
#'       project:
#'       bucket:
#'       service_account_key:
#' ```
#'
#' @param log_threshold The logging threshold level
#'
#' @export
#' @keywords workflow
#'
estimate_fishery_indicators <- function(log_threshold = logger::DEBUG) {
  logger::log_threshold(log_threshold)
  conf <- read_config()

  trips <-
    get_merged_trips(conf) %>%
    fill_missing_regions()

  vessels_metadata <- get_registered_boats(conf)

  municipal_estimations <-
    unique(na.omit(trips$municipality)) %>%
    purrr::set_names() %>%
    purrr::map(
      run_estimations,
      conf = conf,
      trips = trips,
      modelled_taxa = "selected",
      vessels_metadata = vessels_metadata,
      national_level = FALSE
    )

  national_estimations <- get_national_estimates(
    municipal_estimations = municipal_estimations
  )

  results <-
    list(
      national = national_estimations,
      municipal = municipal_estimations
    )

  models_filename <- add_version(conf$models$file_prefix, "rds")
  readr::write_rds(results, models_filename, compress = "gz")
  coasts::upload_cloud_file(
    models_filename,
    conf$storage$google$key,
    conf$storage$google$options
  )
}

estimate_catch <- function(trips) {
  catch_df <-
    trips %>%
    dplyr::mutate(
      landing_period = lubridate::floor_date(
        .data$landing_date,
        unit = "month"
      ),
      landing_id = as.character(.data$landing_id)
    ) %>%
    tidyr::unnest(.data$landing_catch) %>%
    tidyr::unnest(.data$length_frequency) %>%
    dplyr::filter(!is.na(.data$catch)) %>%
    dplyr::group_by(.data$landing_id, .data$landing_period) %>%
    dplyr::summarise(
      landing_catch = sum(.data$catch)
    ) %>%
    dplyr::ungroup() %>%
    dplyr::mutate(
      year = as.character(lubridate::year(.data$landing_period)),
      month = as.character(lubridate::month(.data$landing_period)),
      period = paste(.data$year, .data$month, sep = "-"),
      landing_catch = .data$landing_catch / 1000
    )

  overall_mean <- mean(catch_df$landing_catch, na.rm = TRUE)

  small_groups <-
    catch_df %>%
    dplyr::group_by(.data$landing_period) %>%
    dplyr::mutate(n = dplyr::n()) %>%
    dplyr::filter(.data$n < 3) %>%
    dplyr::ungroup()

  # Create new rows for these groups
  new_rows <- small_groups %>%
    dplyr::slice(rep(1:dplyr::n(), each = 5)) %>%
    dplyr::mutate(landing_catch = overall_mean)

  catch_df <-
    dplyr::bind_rows(catch_df, new_rows) %>%
    dplyr::select(-.data$n) %>%
    dplyr::group_by(.data$landing_period) %>%
    dplyr::summarise(landing_catch = mean(.data$landing_catch)) %>%
    dplyr::ungroup()

  catch_df
}

estimate_catch_taxa <- function(trips, modelled_taxa, conf) {
  if (isTRUE(modelled_taxa == "selected")) {
    taxa_list <- conf$models$modelled_taxa
  } else {
    taxa_list <- conf$models$all_taxa
  }

  catch_df <-
    trips %>%
    dplyr::mutate(
      landing_period = lubridate::floor_date(
        .data$landing_date,
        unit = "month"
      ),
      landing_id = as.character(.data$landing_id)
    ) %>%
    tidyr::unnest(.data$landing_catch) %>%
    tidyr::unnest(.data$length_frequency) %>%
    dplyr::filter(!is.na(.data$catch)) %>%
    dplyr::group_by(.data$landing_id) %>%
    dplyr::mutate(
      grouped_taxa = dplyr::if_else(
        .data$catch_taxon %in% c(taxa_list, "0"),
        .data$catch_taxon,
        "MZZ"
      )
    ) %>%
    dplyr::group_by(
      .data$landing_id,
      .data$landing_period,
      .data$grouped_taxa
    ) %>%
    dplyr::summarise(
      landing_catch = sum(.data$catch),
    ) %>%
    dplyr::ungroup() %>%
    tidyr::complete(
      .data$grouped_taxa,
      tidyr::nesting(
        !!!dplyr::select(
          .,
          tidyselect::all_of(c("landing_id", "landing_period"))
        )
      ),
      fill = list(landing_catch = 0)
    ) %>%
    dplyr::mutate(
      year = as.character(lubridate::year(.data$landing_period)),
      month = as.character(lubridate::month(.data$landing_period)),
      period = paste(.data$year, .data$month, sep = "-"),
      landing_catch = .data$landing_catch / 1000
    ) %>%
    dplyr::filter(.data$grouped_taxa != "0") %>%
    dplyr::group_by(.data$landing_period, .data$grouped_taxa) %>%
    dplyr::summarise(landing_catch = mean(.data$landing_catch, na.rm = T)) %>%
    dplyr::ungroup()
}

estimates_taxa <- function(catch_estimates, general_results, n_boats) {
  national_estimates <-
    general_results %>%
    dplyr::select(-.data$landing_catch) %>%
    dplyr::mutate(
      landing_catch_price = NA,
      catch_price = NA,
      catch = NA
    ) %>%
    dplyr::select(-.data$price_kg)

  estimations <-
    catch_estimates %>%
    split(.$grouped_taxa) %>%
    purrr::map(dplyr::right_join, get_frame()) %>%
    purrr::map(
      ~ .x %>%
        dplyr::mutate(
          grouped_taxa = rep_len(unique(.data$grouped_taxa)[1], nrow(.x))
        )
    ) %>%
    dplyr::bind_rows() %>%
    dplyr::group_by(.data$grouped_taxa) %>%
    dplyr::arrange(.data$landing_period, .by_group = T) %>%
    dplyr::ungroup()

  miss_df <-
    estimations %>%
    dplyr::group_by(.data$grouped_taxa) %>%
    dplyr::count(is.na(.data$landing_catch)) %>%
    dplyr::filter(.data$`is.na(.data$landing_catch)` == TRUE)

  if (nrow(miss_df) == 0) {
    imputed_df <- estimations
  } else {
    set.seed(666)
    imputed_df <-
      estimations %>%
      split(.$grouped_taxa) %>%
      purrr::map(as.data.frame) %>%
      purrr::map(
        Amelia::amelia,
        m = 40,
        ts = "landing_period",
        idvars = c("period", "version", "grouped_taxa"),
        sqrts = c("landing_catch", "month"),
        boot.type = "ordinary"
      ) %>%
      purrr::map(
        ~ purrr::keep(
          .x,
          stringr::str_detect(
            names(.x),
            stringr::fixed("imputations")
          )
        )
      ) %>%
      purrr::map(purrr::flatten) %>%
      purrr::map(dplyr::bind_rows) %>%
      dplyr::bind_rows() %>%
      dplyr::select(!dplyr::starts_with("imp")) %>%
      dplyr::group_by(
        .data$period,
        .data$month,
        .data$version,
        .data$landing_period,
        .data$grouped_taxa
      ) %>%
      dplyr::summarise(dplyr::across(
        .cols = dplyr::everything(),
        ~ mean(.x)
      )) %>%
      dplyr::ungroup()
  }

  estimations_per_taxa <-
    imputed_df %>%
    dplyr::select(-c(.data$version)) %>%
    dplyr::arrange(.data$landing_period) %>%
    dplyr::left_join(
      national_estimates,
      by = c("period", "month", "landing_period")
    ) %>%
    dplyr::mutate(
      catch = .data$landing_catch * .data$n_landings_per_boat * n_boats
    ) %>%
    split(.$grouped_taxa) %>%
    purrr::map(
      ~ dplyr::mutate(
        .,
        grouped_taxa = rep(na.omit(unique(.$grouped_taxa)), nrow(.))
      )
    ) %>%
    dplyr::bind_rows() %>%
    dplyr::arrange(.data$landing_period) %>%
    dplyr::ungroup()

  estimations_per_taxa
}

estimate_value <- function(trips) {
  value_df <-
    trips %>%
    dplyr::select(.data$landing_date, .data$catch_price) %>%
    dplyr::mutate(
      landing_period = lubridate::floor_date(.data$landing_date, unit = "month")
    ) %>%
    dplyr::filter(!is.na(.data$landing_period), !is.na(.data$catch_price)) %>%
    dplyr::mutate(
      year = as.character(lubridate::year(.data$landing_period)),
      month = as.character(lubridate::month(.data$landing_period)),
      period = paste(.data$year, .data$month, sep = "-")
    )

  overall_mean <- mean(value_df$catch_price, na.rm = TRUE)

  small_groups <-
    value_df %>%
    dplyr::group_by(.data$landing_period) %>%
    dplyr::mutate(n = dplyr::n()) %>%
    dplyr::filter(.data$n < 3) %>%
    dplyr::ungroup()

  # Create new rows for these groups
  new_rows <- small_groups %>%
    dplyr::slice(rep(1:dplyr::n(), each = 5)) %>%
    dplyr::mutate(catch_price = overall_mean)

  value_df <-
    dplyr::bind_rows(value_df, new_rows) %>%
    dplyr::select(-.data$n) %>%
    dplyr::group_by(.data$landing_period) %>%
    dplyr::summarise(catch_price = mean(.data$catch_price, na.rm = T)) %>%
    dplyr::right_join(get_frame()) %>%
    dplyr::rename(landing_catch_price = .data$catch_price) %>%
    dplyr::ungroup()

  value_df
}

estimate_landings <- function(trips) {
  landings_df <-
    trips %>%
    dplyr::mutate(
      landing_period = lubridate::floor_date(
        .data$tracker_trip_end,
        unit = "month"
      ),
      last_seen_period = lubridate::floor_date(
        .data$tracker_last_seen,
        unit = "month"
      )
    ) %>%
    # dplyr::filter(!is.na(.data$landing_period)) %>%
    dplyr::group_by(.data$tracker_imei, .data$landing_period) %>%
    dplyr::summarise(
      n_landings = dplyr::n_distinct(.data$tracker_trip_id),
      # need these two to know when the tracking started and ended
      first_trip = min(.data$landing_period),
      last_seen = max(.data$last_seen_period)
    ) %>%
    dplyr::ungroup() %>%
    # Need to account for months that are no present in the data
    tidyr::complete(
      .data$tracker_imei,
      .data$landing_period,
      fill = list(n_landings = NA)
    ) %>%
    dplyr::group_by(.data$tracker_imei) %>%
    # Removing observations from the first and last month as they are not complete
    dplyr::filter(
      .data$landing_period > dplyr::first(na.omit(.data$first_trip)),
      .data$landing_period < dplyr::first(na.omit(.data$last_seen))
    ) %>%
    dplyr::select(-.data$first_trip, -.data$last_seen) %>%
    dplyr::ungroup() %>%
    dplyr::mutate(
      year = as.character(lubridate::year(.data$landing_period)),
      month = as.character(lubridate::month(.data$landing_period)),
      period = paste(.data$year, .data$month, sep = "-"),
      version = dplyr::case_when(
        .data$landing_period <= "2019-05-01" ~ "v1",
        .data$landing_period > "2019-05-01" ~ "v2"
      )
    ) %>%
    dplyr::ungroup()

  landings_df
}


estimate_indicators <- function(
  value_estimate,
  landings_estimate,
  catch_estimate,
  n_boats
) {
  n_landings <-
    landings_estimate |>
    dplyr::group_by(
      .data$period,
      .data$month,
      .data$version,
      .data$landing_period
    ) |>
    dplyr::summarise(
      n_landings_per_boat = mean(.data$n_landings, na.rm = T),
      .groups = "drop"
    ) |>
    dplyr::mutate(month = as.integer(.data$month))

  estimations <-
    list(
      n_landings,
      value_estimate,
      catch_estimate
    ) %>%
    purrr::reduce(dplyr::full_join) %>%
    dplyr::right_join(
      get_frame(),
      by = c("period", "month", "landing_period", "version")
    ) %>%
    dplyr::mutate(
      landing_catch = ifelse(
        .data$landing_catch < 0.5,
        NA_real_,
        .data$landing_catch
      ),
      landing_catch_price = ifelse(
        .data$landing_catch_price < 0.5,
        NA_real_,
        .data$landing_catch_price
      )
    ) %>%
    dplyr::arrange(.data$landing_period) |>
    as.data.frame()

  set.seed(666)
  imputed_df <-
    Amelia::amelia(
      estimations,
      m = 40,
      ts = "landing_period",
      idvars = c("period", "version"),
      sqrts = c(
        "landing_catch",
        "landing_catch_price",
        "n_landings_per_boat",
        "month"
      ),
      boot.type = "ordinary"
    )

  imputed_id <- dplyr::tibble(
    is_imputed = dplyr::as_tibble(imputed_df$missMatrix)$landing_catch
  )

  # First process the Amelia imputations
  processed_data <-
    imputed_df$imputations %>%
    purrr::discard(is.na(.)) %>%
    purrr::compact() %>%
    dplyr::bind_rows() %>%
    dplyr::group_by(
      .data$period,
      .data$month,
      .data$version,
      .data$landing_period
    ) %>%
    dplyr::summarise(dplyr::across(.cols = dplyr::everything(), ~ mean(.x))) %>%
    dplyr::ungroup() %>%
    dplyr::arrange(.data$landing_period) %>%
    dplyr::bind_cols(imputed_id) %>%
    dplyr::mutate(
      price_kg = .data$landing_catch_price / .data$landing_catch,
      price_kg = ifelse(.data$price_kg > 15, NA_real_, .data$price_kg),
      landing_catch = ifelse(
        .data$price_kg > 15,
        NA_real_,
        .data$landing_catch
      ),
      landing_catch_price = ifelse(
        .data$price_kg > 15,
        NA_real_,
        .data$landing_catch_price
      )
    )

  # Instead of MICE, use a simpler imputation for the remaining NAs
  # Identify which rows need imputation
  needs_imputation <- is.na(processed_data$price_kg) |
    is.na(processed_data$landing_catch) |
    is.na(processed_data$landing_catch_price)

  if (any(needs_imputation)) {
    # Use time-series aware imputation with zoo package

    # Create 5 imputed datasets (to match your original m=5)
    imputed_datasets <- list()

    for (i in 1:5) {
      # Add small random noise for each iteration to create variation
      temp_data <- processed_data

      # Impute using time series interpolation with some randomness
      for (col in c("price_kg", "landing_catch", "landing_catch_price")) {
        # Get mean and sd for adding noise
        col_mean <- mean(temp_data[[col]], na.rm = TRUE)
        col_sd <- stats::sd(temp_data[[col]], na.rm = TRUE) * 0.1 # 10% noise

        # Interpolate missing values
        imputed_values <- zoo::na.approx(
          temp_data[[col]],
          na.rm = FALSE,
          rule = 2
        )

        # Add small random noise to imputed values
        na_indices <- is.na(temp_data[[col]])
        if (any(na_indices)) {
          noise <- stats::rnorm(sum(na_indices), 0, col_sd)
          imputed_values[na_indices] <- imputed_values[na_indices] + noise
          temp_data[[col]] <- imputed_values
        }
      }

      imputed_datasets[[i]] <- temp_data
    }

    # Complete processing as in your original code
    estimations_total <-
      imputed_datasets %>%
      purrr::map(dplyr::bind_rows) %>%
      dplyr::bind_rows() %>%
      dplyr::as_tibble() %>%
      dplyr::mutate(
        catch_price = .data$landing_catch_price *
          .data$n_landings_per_boat *
          n_boats,
        catch = .data$landing_catch * .data$n_landings_per_boat * n_boats
      ) %>%
      dplyr::select(-c(.data$version)) %>%
      dplyr::group_by(
        .data$period,
        .data$month,
        .data$landing_period,
        .data$is_imputed
      ) %>%
      dplyr::summarise(dplyr::across(
        .cols = dplyr::everything(),
        ~ mean(.x)
      )) %>%
      dplyr::ungroup() %>%
      dplyr::arrange(.data$landing_period) %>%
      dplyr::mutate(n_boats = rep(n_boats))
  } else {
    # If no imputation needed, process directly
    estimations_total <-
      processed_data %>%
      dplyr::mutate(
        catch_price = .data$landing_catch_price *
          .data$n_landings_per_boat *
          n_boats,
        catch = .data$landing_catch * .data$n_landings_per_boat * n_boats
      ) %>%
      dplyr::select(-c(.data$version)) %>%
      dplyr::group_by(
        .data$period,
        .data$month,
        .data$landing_period,
        .data$is_imputed
      ) %>%
      dplyr::summarise(dplyr::across(
        .cols = dplyr::everything(),
        ~ mean(.x)
      )) %>%
      dplyr::ungroup() %>%
      dplyr::arrange(.data$landing_period) %>%
      dplyr::mutate(n_boats = rep(n_boats))
  }

  estimations_total
}

run_estimations <- function(
  conf,
  trips,
  region,
  vessels_metadata,
  modelled_taxa,
  national_level = FALSE
) {
  # region <- "Lautem"
  # vessels_metadata <- vessels_stats
  if (isTRUE(national_level)) {
    trips_region <- trips
    region_boats <- sum(vessels_metadata$n_boats)
    municipality <- "Timor"
  } else {
    trips_region <-
      trips %>%
      dplyr::filter(.data$municipality == region)

    region_boats <-
      vessels_metadata %>%
      dplyr::filter(.data$reporting_region == region) %>%
      dplyr::summarise(n_boats = sum(.data$n_boats, na.rm = T)) %>%
      magrittr::extract2("n_boats")
  }

  message("Modelling ", region)
  landings_estimate <- estimate_landings(trips_region)
  value_estimate <- estimate_value(trips_region)
  catch_estimate <- estimate_catch(trips_region)
  results <- estimate_indicators(
    value_estimate,
    landings_estimate,
    catch_estimate,
    n_boats = region_boats
  )

  message("Modelling ", region, " taxa")
  catch_taxa_estimates <- estimate_catch_taxa(
    trips_region,
    modelled_taxa = modelled_taxa,
    conf = conf
  )
  taxa_estimates <- estimates_taxa(
    catch_taxa_estimates,
    results,
    n_boats = region_boats
  )
  message("Estimate taxa catch by relative composition")
  results_per_taxa <- model_taxa_porportion(results, taxa_estimates) %>%
    dplyr::mutate(catch = ifelse(is.na(.data$catch), 0, .data$catch))

  all_results <-
    list(
      aggregated = results,
      taxa = results_per_taxa
    )
}


get_national_estimates <- function(municipal_estimations = NULL) {
  aggregated <-
    municipal_estimations %>%
    purrr::map(
      ~ purrr::keep(
        .x,
        stringr::str_detect(
          names(.x),
          stringr::fixed("aggregated")
        )
      )
    ) %>%
    purrr::flatten() %>%
    purrr::set_names(names(municipal_estimations)) %>%
    dplyr::bind_rows() %>%
    dplyr::group_by(.data$period, .data$month, .data$landing_period) %>%
    dplyr::summarise(
      landing_catch_price = mean(.data$landing_catch_price, na.rm = T),
      n_landings_per_boat = mean(.data$n_landings_per_boat, na.rm = T),
      landing_catch = mean(.data$landing_catch, na.rm = T),
      catch_price = sum(.data$catch_price, na.rm = T),
      catch = sum(.data$catch, na.rm = T),
      price_kg = stats::median(.data$price_kg, na.rm = T)
    ) %>%
    dplyr::ungroup() %>%
    dplyr::arrange(.data$landing_period)

  taxa <-
    municipal_estimations %>%
    purrr::map(
      ~ purrr::keep(
        .x,
        stringr::str_detect(
          names(.x),
          stringr::fixed("taxa")
        )
      )
    ) %>%
    purrr::flatten() %>%
    purrr::set_names(names(municipal_estimations)) %>%
    dplyr::bind_rows() %>%
    dplyr::group_by(
      .data$period,
      .data$month,
      .data$landing_period,
      .data$grouped_taxa
    ) %>%
    dplyr::summarise(
      landing_catch_price = mean(.data$landing_catch_price, na.rm = TRUE),
      n_landings_per_boat = mean(.data$n_landings_per_boat, na.rm = TRUE),
      landing_catch = mean(.data$landing_catch, na.rm = TRUE),
      catch_price = sum(.data$catch_price),
      catch = sum(.data$catch)
    ) %>%
    dplyr::ungroup() %>%
    dplyr::arrange(.data$landing_period)

  list(
    aggregated = aggregated,
    taxa = taxa
  )
}

get_frame <- function() {
  dplyr::tibble(
    landing_period = seq(as.Date("2018-1-1"), Sys.Date(), by = "month")
  ) %>%
    dplyr::mutate(
      year = as.character(lubridate::year(.data$landing_period)),
      month = as.integer(lubridate::month(.data$landing_period)),
      period = paste(.data$year, .data$month, sep = "-"),
      version = dplyr::case_when(
        .data$landing_period <= "2019-05-01" ~ "v1",
        .data$landing_period > "2019-05-01" ~ "v2"
      )
    ) %>%
    dplyr::select(
      .data$landing_period,
      .data$period,
      .data$month,
      .data$version
    )
}

#' Fill missing regions
#'
#' Replace empty region data based on boats geographic activity (trough tracker imeis)
#'
#' @param trips Dataframe  with Timor validated trips.
#'
#' @return A dataframe with filled regions (where possible).
#' @keywords helper
#' @export
#'
#' @examples
#' \dontrun{
#' fill_missing_regions(trips)
#' }
fill_missing_regions <- function(trips = NULL) {
  imei_regions <-
    trips %>%
    dplyr::filter(!is.na(.data$tracker_imei)) %>%
    dplyr::select(.data$tracker_imei, .data$municipality) %>%
    dplyr::group_by(.data$tracker_imei) %>%
    dplyr::count(.data$municipality) %>%
    dplyr::filter(!is.na(.data$municipality)) %>%
    dplyr::group_by(.data$tracker_imei) %>%
    dplyr::arrange(dplyr::desc(.data$n), .by_group = TRUE) %>%
    dplyr::summarise(municipality = dplyr::first(.data$municipality)) %>%
    dplyr::rename(municipality_fill = .data$municipality) %>%
    dplyr::ungroup()

  dplyr::full_join(trips, imei_regions, by = "tracker_imei") %>%
    dplyr::mutate(
      municipality = dplyr::case_when(
        is.na(.data$municipality) ~ .data$municipality_fill,
        TRUE ~ municipality
      )
    ) %>%
    dplyr::select(-.data$municipality_fill)
}

model_taxa_porportion <- function(aggregated_results, taxa_results) {
  t_results <-
    aggregated_results %>%
    dplyr::select(
      -c(
        .data$month,
        .data$is_imputed,
        .data$n_boats,
        .data$landing_catch_price,
        .data$n_landings_per_boat,
        .data$catch_price,
        .data$landing_catch,
        .data$price_kg
      )
    ) %>%
    dplyr::rename(tot_catch = .data$catch)

  results_taxa <-
    taxa_results %>%
    dplyr::select(-c(.data$is_imputed, .data$n_boats)) %>%
    dplyr::rename(catch_taxa = .data$catch) %>%
    dplyr::group_by(.data$landing_period) %>%
    dplyr::mutate(
      tot_catch_taxa = sum(.data$catch_taxa),
      taxa_prop = (.data$catch_taxa / .data$tot_catch_taxa) * 100
    ) %>%
    dplyr::select(-c(.data$tot_catch_taxa, .data$catch_taxa)) %>%
    dplyr::ungroup()

  estimations_per_taxa <-
    dplyr::left_join(
      results_taxa,
      t_results,
      by = c("landing_period", "period")
    ) %>%
    dplyr::mutate(
      catch = (.data$taxa_prop / 100) * .data$tot_catch
    ) %>%
    dplyr::select(-c(.data$taxa_prop, .data$tot_catch))

  estimations_per_taxa
}
