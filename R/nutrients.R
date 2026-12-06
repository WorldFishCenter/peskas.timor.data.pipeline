#' Nutrient composition and RDI
#'
#' These feed the Timor portal (`portal-*.json`) only; the dashboard's
#' nutrients are coasts' taxa traits. Both read the invertebrates' FAO values
#' from coasts' table. The rest stays here until the Timor portal retires: a
#' candidate to move to coasts, which already computes the same nutrients.
#'
#' @keywords internal
#' @name nutrients
NULL

#' Get taxa nutritional values
#'
#' Download the modelled nutrional properties of each taxa according to
#' Hicks et al., 2019 (\url{https://www.nature.com/articles/s41586-019-1592-6}).
#' The table of nutrients for each taxon is directly called from the paper
#' repository (\url{https://github.com/mamacneil/NutrientFishbase}).
#'
#' Starting units for each nutrient:
#'  - mg/100g: Calcium, Iron and Zinc.
#'  - μg/100g: Selenium and Vitamin A.
#'  - g/100g: Omega 3 and Protein.
#'
#'
#' @param conf The configuration file.
#' @param expanded Optional pre-computed taxon-to-species expansion from
#'   [get_morphometric_tables()], to avoid a second FishBase round-trip.
#' @param summarise Whether you want to summarise the nutritional values for each
#' group. The function use the median by default.
#' @param convert Whether you want to convert the nutritional values units to
#' grams. See details for the default starting units.
#'
#'
#' @return A data frame with nutritional values for each taxa group.
#' @keywords helper
#' @export
#'
get_nutrients_table <- function(
  conf,
  expanded = NULL,
  summarise = TRUE,
  convert = TRUE
) {
  logger::log_info("Retrieving nutritional values for each taxa group.")
  rfish_tab <- get_taxa_expansion(conf, expanded)
  # get invertebrates nutrients
  fao_groups <- get_fao_composition()

  logger::log_info("Get nutritional fishbase estimates")
  unique_species <- unique(rfish_tab$Species[!is.na(rfish_tab$Species)])

  nutrients_tab <-
    rfishbase::estimate(species_list = unique_species) %>% # get updated nutrients values
    dplyr::select(!dplyr::contains("_")) %>%
    dplyr::select(.data$SpecCode, .data$Calcium:.data$Zinc) %>%
    dplyr::right_join(rfish_tab) %>%
    dplyr::select(
      .data$interagency_code,
      .data$SpecCode,
      .data$Calcium:.data$Zinc
    ) %>%
    na.omit() %>%
    dplyr::group_by(.data$interagency_code, .data$SpecCode) %>%
    dplyr::summarise(dplyr::across(dplyr::everything(), ~ dplyr::first(.x))) %>%
    dplyr::ungroup() %>%
    dplyr::select(
      .data$interagency_code,
      Selenium_mu = .data$Selenium,
      Zinc_mu = .data$Zinc,
      Protein_mu = .data$Protein,
      Omega_3_mu = .data$Omega3,
      Calcium_mu = .data$Calcium,
      Iron_mu = .data$Iron,
      Vitamin_A_mu = .data$VitaminA
    ) %>%
    dplyr::filter(
      !.data$interagency_code %in% unique(fao_groups$interagency_code)
    ) %>%
    dplyr::bind_rows(fao_groups) %>%
    dplyr::filter(!.data$interagency_code == "FLY")

  # use predicted FLY nutrient values from
  fly_group <-
    dplyr::tibble(
      Selenium_mu = 40.6528,
      Zinc_mu = 1.44887,
      Protein_mu = 17.09566,
      Omega_3_mu = 0.2460711,
      Calcium_mu = 423.1434,
      Iron_mu = 2.109762,
      Vitamin_A_mu = 25.77763,
      interagency_code = "FLY"
    )

  nutrients_tab <-
    nutrients_tab %>%
    dplyr::bind_rows(fly_group)

  # A taxon with no row here contributes nothing to any published nutrient
  # figure, silently — `join_weights()` left-joins and the `NA`s sum to zero.
  # `TUN` was in that state for the life of the pipeline, which is 51% of
  # landed weight supplying no nutrients at all; it was found on 2026-09-05
  # when the taxa path stopped resolving `Thunnini` through a common-name
  # lookup that never reached the expansion. This is a warning rather than an
  # error because a genuine gap is possible — `get_fao_composition()` covers
  # the invertebrates FishBase does not, but not all of them.
  uncovered <- setdiff(
    unique(rfish_tab$interagency_code),
    nutrients_tab$interagency_code
  )
  if (length(uncovered) > 0) {
    logger::log_warn(
      "No nutrient values for {length(uncovered)} taxa: ",
      "{paste(sort(uncovered), collapse = ', ')}"
    )
  }

  if (isTRUE(convert)) {
    nutrients_tab <-
      nutrients_tab %>%
      dplyr::mutate(dplyr::across(
        c(.data$Zinc_mu, .data$Calcium_mu, .data$Iron_mu),
        ~ (.x / 1000) / 100
      )) %>%
      dplyr::mutate(dplyr::across(
        c(.data$Selenium_mu, .data$Vitamin_A_mu),
        ~ (.x / 1000000) / 100
      )) %>%
      dplyr::mutate(dplyr::across(
        c(.data$Omega_3_mu, .data$Protein_mu),
        ~ (.x / 1) / 100
      ))
  }
  if (isTRUE(summarise)) {
    nutrients_tab <-
      nutrients_tab %>%
      dplyr::group_by(.data$interagency_code) %>%
      dplyr::summarise_all(stats::median, na.rm = TRUE)
  }

  nutrients_tab %>%
    dplyr::mutate_at(
      dplyr::vars(.data$Selenium_mu:.data$Vitamin_A_mu),
      ~ tidyr::replace_na(., stats::median(., na.rm = TRUE))
    )
}
#' Get FAO Food Composition Data
#'
#' The raw-flesh entries of the FAO/INFOODS fish and shellfish table for
#' octopus, squids, cockles, shrimps, crabs and lobsters, from the table coasts
#' ships (`fao-invertebrate-nutrients.csv`, coasts >= 4.30.0), under the taxon
#' code each group lands as in Timor.
#'
#' @return
#' A tibble with values for various nutrients for each category of marine
#' food items. The columns include `Protein_mu`, `Calcium_mu`, `Iron_mu`, `Zinc_mu`,
#' `Selenium_mu`, `Vitamin_A_mu`, and `Omega_3_mu`.
#'
#' @examples
#' get_fao_composition()
#'
#' @keywords helper
#' @export
get_fao_composition <- function() {
  timor_code <- c(
    octopus = "OCZ",
    squid = "IAX",
    clam = "COZ",
    shrimp = "PEZ",
    crab = "CRA",
    lobster = "SLV"
  )
  system.file("extdata", "fao-invertebrate-nutrients.csv", package = "coasts") |>
    readr::read_csv(show_col_types = FALSE) |>
    dplyr::transmute(
      interagency_code = unname(timor_code[.data$group]),
      Protein_mu = .data$protein_g,
      Calcium_mu = .data$calcium_mg,
      Iron_mu = .data$iron_mg,
      Zinc_mu = .data$zinc_mg,
      Selenium_mu = .data$selenium_ug,
      Vitamin_A_mu = .data$vitamin_a_ug,
      Omega_3_mu = .data$omega3_g
    )
}
