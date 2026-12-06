# One landing with two catches, each spread over length bins, plus a landing
# with no catch at all. `bin` values mirror the real table: 5 cm-wide bins, most
# of them empty.
bins <- tidyr::tibble(
  submission_id = c(1L, 1L, 1L, 1L, 1L, 2L),
  survey_version = "v3",
  landing_date = as.Date("2026-01-02"),
  gaul_1_code = "3089",
  gaul_1_name = "Dili",
  gaul_2_code = "131705",
  gaul_2_name = "Atauro",
  landing_site = "Beloi",
  n_fishers = 3,
  trip_duration = 4.5,
  gear = "Gill Net",
  vessel_type = "Canoes",
  catch_habitat = "Reef",
  catch_outcome = "1",
  n_catch = c(1L, 1L, 1L, 2L, 2L, 1L),
  catch_taxon = c("SDX", "SDX", "SDX", "TUN", "TUN", "0"),
  scientific_name = c(rep("Decapterus spp", 3), "Thunnini", "Thunnini", NA),
  length = c(7.5, 12.5, 17.5, 22.5, 27.5, NA),
  n_individuals = c(2, 0, 8, 1, NA, NA),
  catch_kg = c(0.5, NA, 4, 2, NA, NA),
  catch_price = c(rep(30, 5), 0)
)

conf <- list(
  ingestion = list(landings = list(v3 = list(asset_id = "asset3")))
)

api <- peskas.timor.data.pipeline:::api_trips(bins, conf)

test_that("the emitted schema is the cross-country contract", {
  expect_equal(
    names(api),
    c(
      "survey_organization",
      "survey_id",
      "trip_id",
      "landing_date",
      "gaul_1_code",
      "gaul_1_name",
      "gaul_2_code",
      "gaul_2_name",
      "landing_site",
      "n_fishers",
      "trip_duration_hrs",
      "gear",
      "vessel_type",
      "catch_habitat",
      "catch_outcome",
      "n_catch",
      "catch_taxon",
      "scientific_name",
      "length_cm",
      "n_fish",
      "catch_kg",
      "catch_price",
      "tot_catch_kg",
      "tot_catch_price"
    )
  )
  expect_type(api$n_catch, "integer")
  expect_type(api$n_fish, "integer")
  expect_s3_class(api$landing_date, "Date")
  expect_equal(api$survey_organization, rep("MAF", 4))
  expect_equal(api$survey_id, rep("asset3", 4))
  expect_equal(api$trip_id, c("TRIP_1", "TRIP_1", "TRIP_1", "TRIP_2"))
})

test_that("each size class with fish is a row, and no weight is lost", {
  expect_equal(nrow(api), 4L)
  expect_equal(
    sum(api$catch_kg, na.rm = TRUE),
    sum(bins$catch_kg, na.rm = TRUE)
  )
  # catch 1: the empty 12.5 bin is dropped
  expect_equal(api$catch_kg[which(api$catch_taxon == "SDX")], c(0.5, 4))
})

test_that("length_cm is the size class and n_fish its count", {
  expect_equal(api$length_cm[which(api$catch_taxon == "SDX")], c(7.5, 17.5))
  expect_equal(api$n_fish[which(api$catch_taxon == "SDX")], c(2L, 8L))
  # catch 2: the 27.5 bin has no count
  expect_equal(api$length_cm[which(api$catch_taxon == "TUN")], 22.5)
  expect_equal(api$n_fish[which(api$catch_taxon == "TUN")], 1L)
  # a landing with no catch has no length and no count
  expect_true(is.na(api$length_cm[is.na(api$catch_taxon)]))
  expect_true(is.na(api$n_fish[is.na(api$catch_taxon)]))
})

test_that("a size class without fish keeps its weight", {
  weighed <- dplyr::mutate(bins, catch_kg = c(0.5, 1, 4, 2, NA, NA))
  out <- peskas.timor.data.pipeline:::api_trips(weighed, conf)
  expect_equal(sum(out$catch_kg, na.rm = TRUE), 7.5)
})

test_that("nothing weighable becomes NA rather than zero", {
  expect_true(is.na(api$catch_kg[is.na(api$catch_taxon)]))
  expect_true(is.na(api$tot_catch_kg[is.na(api$catch_taxon)]))
})

test_that("the landing's revenue is tot_catch_price and catch_price is NA", {
  expect_true(all(is.na(api$catch_price)))
  expect_equal(api$tot_catch_price, c(30, 30, 30, 0))
  # tot_catch_kg is the landing's total, repeated on each of its rows
  expect_equal(api$tot_catch_kg[api$trip_id == "TRIP_1"], rep(6.5, 3))
})

test_that("the no-catch sentinel becomes NA, as in the other countries", {
  expect_true(is.na(api$catch_taxon[api$trip_id == "TRIP_2"]))
})

test_that("nesting the validated catch ignores the columns the API added", {
  # `tidyr::nest()` groups on every column it is not nesting, so the columns
  # `rename_validated_catch()` gained for the API export would silently change
  # the artefact the portal reads. `nest_landing_catch()` selects first.
  catch <- tidyr::tibble(
    submission_id = 1L,
    n_catch = c(1L, 1L),
    catch_taxon = "SDX",
    catch_use = "food",
    length_type = NA_character_,
    length = c(7.5, 12.5),
    number_of_fish = c(2, 3),
    catch = c(0.5, 1),
    Zinc_mu = c(0.1, 0.2)
  )
  nested <- peskas.timor.data.pipeline:::nest_landing_catch(catch)

  expect_equal(
    nested,
    peskas.timor.data.pipeline:::nest_landing_catch(
      dplyr::mutate(catch, catch_outcome = c("1", "0"), scientific_name = "x")
    )
  )
  expect_equal(nrow(nested$landing_catch[[1]]), 1L)
})

# As coasts::summarize_data() writes them with `dashboard_districts`: each
# municipality under its GAUL level 1 code and name, Atauro under its own.
districts <- tidyr::tibble(
  gaul_1_code = c("3086", "3089", "3089", "3093"),
  gaul_1_name = c("Baucau", "Dili", "Dili", "Liqui\u00E7\u00E1"),
  gaul_2_code = c("3086", "131705", "3089", "3093"),
  gaul_2_name = c("Baucau", "Atauro", "Dili", "Liqui\u00E7\u00E1"),
  date = as.POSIXct("2026-01-01", tz = "UTC"),
  n_submissions = c(40L, 12L, NA, 5L),
  n_fishers = c(2.5, 3, NA, 2),
  trip_duration_hrs = c(5, 6, NA, 4),
  mean_catch_kg = c(25, 15, NaN, 10),
  mean_catch_price = c(70, 50, NaN, 30),
  mean_price_kg = 3,
  mean_cpue = 1,
  mean_rpue = 2
)
model_month <- function(boats) {
  list(aggregated = tidyr::tibble(
    # As the model stores it: midnight in Dili, the day before in UTC.
    landing_period = as.POSIXct("2026-01-01", tz = "Asia/Dili"),
    n_landings_per_boat = 10, n_boats = boats, catch = 5000, catch_price = 1e4
  ))
}
municipal <- list(
  Baucau = model_month(433),
  Atauro = model_month(348),
  Dili = model_month(365),
  Liquica = model_month(300)
)

test_that("district-months are one row per reporting region, in 23 columns", {
  out <- peskas.timor.data.pipeline:::api_district_months(districts, municipal)

  expect_equal(names(out), c(
    "country", "month", "gaul_1_code", "gaul_1_name", "gaul_2_code",
    "gaul_2_name", "n_submissions", "mean_n_fishers", "mean_trip_duration_hrs",
    "mean_catch_kg", "mean_catch_price", "mean_price_kg", "mean_cpue",
    "mean_rpue", "estimated_fishing_trips", "estimated_catch_tn",
    "estimated_revenue", "sampling_rate", "estimated_fishing_trips_fao",
    "estimated_catch_tn_fao", "estimated_revenue_fao",
    "relative_error_catch_fao", "relative_error_revenue_fao"
  ))
  # Baucau, then Dili's Atauro apart from the rest of Dili, then Liquiçá.
  expect_equal(out$gaul_1_name, c("Baucau", "Dili", "Dili", "Liqui\u00E7\u00E1"))
  # Only Atauro is a GAUL level 2 unit, so only it has a gaul_2.
  expect_equal(out$gaul_2_name, c(NA, "Atauro", NA, NA))
  expect_equal(out$gaul_2_code, c(NA, "131705", NA, NA))
  expect_equal(out$n_submissions, c(40L, 12L, 0L, 5L))
  expect_equal(out$mean_catch_kg[c(1, 2, 4)], c(25, 15, 10))
  # A region with no surveyed trip has no means, but keeps the model's figures.
  expect_true(is.na(out$mean_catch_kg[3]))
  # Liquiçá meets the model's Liquica.
  expect_equal(out$estimated_fishing_trips, c(4330, 3480, 3650, 3000))
  expect_equal(out$estimated_catch_tn, c(5, 5, 5, 5))
})

test_that("district-months refuse summaries that are not per municipality", {
  posts <- dplyr::mutate(
    districts[c(1, 1), ],
    gaul_2_code = c("131687", "131690"),
    gaul_2_name = c("Baucau", "Vemasse")
  )
  expect_error(
    peskas.timor.data.pipeline:::api_district_months(posts, municipal),
    "one row per municipality and month"
  )
})

test_that("habitats take the names the other countries publish", {
  deep <- dplyr::mutate(bins, catch_habitat = c(rep("Deep", 5), "Beach"))
  out <- peskas.timor.data.pipeline:::api_trips(deep, conf)
  expect_equal(unique(out$catch_habitat), c("Open sea", "Shore"))
  expect_equal(unique(api$catch_habitat), "Reef")
})

test_that("the dashboard's estimates are the model's, by GAUL name and UTC month", {
  out <- peskas.timor.data.pipeline:::dashboard_estimates(
    list(Lautem = model_month(433), Atauro = model_month(348))
  )
  expect_equal(out$gaul_2_name, c("Lautém", "Atauro"))
  # The summaries' months are UTC midnight, which the dashboard joins on.
  expect_equal(out$date_month, rep(as.POSIXct("2026-01-01", tz = "UTC"), 2))
  expect_equal(out$estimated_total_trips, c(4330, 3480))
  expect_equal(out$estimated_total_catch_kg, c(5000, 5000))
  expect_equal(out$estimated_total_revenue, c(1e4, 1e4))
})

test_that("the dashboard's estimates come with an empty fleet", {
  withr::local_dir(withr::local_tempdir())
  written <- NULL
  local_mocked_bindings(
    read_config = function() {
      list(
        surveys = list(aggregated = list(file_prefix = "timor-aggregated")),
        storage = list(google = list(key = "gcs", options = list()))
      )
    },
    get_models = function(conf) {
      list(municipal = list(Atauro = model_month(348)))
    }
  )
  local_mocked_bindings(
    upload_cloud_file = function(file, ...) written <<- readr::read_rds(file),
    .package = "coasts"
  )
  export_dashboard_estimates(log_threshold = logger::FATAL)

  expect_equal(written$district_totals$gaul_2_name, "Atauro")
  # What coasts::export_collection_stats() reads per district: no GPS trips.
  fleet <- written$fleet_estimates
  expect_named(
    fleet,
    c("gaul_2_name", "date_month", "sample_total_trips", "sample_boats_tracked")
  )
  expect_equal(nrow(fleet), 0)
  expect_s3_class(fleet$date_month, "POSIXct")
})

test_that("a reporting region and its GAUL name map both ways", {
  regions <- c("Liquica", "Lautem", "Oecusse", "Dili", "Atauro")
  geo <- tidyr::tibble(
    gaul_1_name = c(peskas.timor.data.pipeline:::region_gaul_name(regions[1:4]), "Dili"),
    gaul_2_name = c("Maubara", "Tutuala", "Nitibe", "Cristo Rei", "Atauro")
  )
  expect_equal(
    peskas.timor.data.pipeline:::frame_reporting_region(geo)$reporting_region,
    regions
  )
})
