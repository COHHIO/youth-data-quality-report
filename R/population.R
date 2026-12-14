#' Build the entry and exit populations for the period
#'
#' @description The population is the denominator of every response rate:
#'   enrollments that started in the period (entries) and enrollments that
#'   ended in the period (exits). Each row carries its `project_id`, so the
#'   report can filter to one grantee, and the flags that define which
#'   clients a data element is required for (see [filter_universe()]).
#'
#'   Exits without a matching enrollment are left out, because they cannot
#'   be attributed to a project; they are reported by
#'   [build_check_inputs()] as orphan records instead.
#'
#' @param dm (List) Data model from `ryha::create_dm()`.
#' @param period (List) `start` and `end` dates, from [read_config()].
#'
#' @return (List) `entries` and `exits`, each a data frame with the ID
#'   columns, `project_id` (Character), `household_id`, `age` (Numeric, age at
#'   entry in whole years), and `is_adult`, `is_hoh`, `is_hoh_and_or_adult`
#'   (each `"Yes"`, `"No"`, or `"Unknown"`).
build_population <- function(dm, period) {
  enrollments <- classify_enrollments(dm = dm)

  entries <- enrollments |>
    dplyr::filter(
      entry_date >= period$start,
      entry_date <= period$end
    ) |>
    dplyr::select(-entry_date)

  exits <- dm$exit |>
    dplyr::mutate(exit_date = as.Date(exit_date)) |>
    dplyr::filter(
      exit_date >= period$start,
      exit_date <= period$end
    ) |>
    dplyr::select(dplyr::all_of(id_columns())) |>
    dplyr::inner_join(
      y = enrollments |>
        dplyr::select(-entry_date),
      by = id_columns()
    )

  list(
    entries = entries,
    exits = exits
  )
}


#' Compute age and household role flags for every enrollment
#'
#' @description Age is measured at project entry. A client is an adult from
#'   age 18. The head of household flag is unknown when the relationship was
#'   not collected, and the combined flag is unknown when neither part can
#'   decide it. These rules match the report before the `{targets}` refactor.
#'
#' @inheritParams build_population
#'
#' @return (Data frame) One row per enrollment with the ID columns,
#'   `project_id`, `household_id`, `entry_date`, `age`, and the three flags.
#' @noRd
classify_enrollments <- function(dm) {
  dm$enrollment |>
    dplyr::left_join(
      y = dm$client |>
        dplyr::select(personal_id, organization_id, dob),
      by = c("personal_id", "organization_id")
    ) |>
    dplyr::mutate(
      entry_date = as.Date(entry_date),
      project_id = as.character(project_id),
      relationship_to_ho_h = as.character(relationship_to_ho_h),
      age = compute_age(
        dob = dob,
        date = entry_date
      ),
      is_adult = dplyr::case_when(
        age >= 18 ~ "Yes",
        age < 18 ~ "No",
        .default = "Unknown"
      ),
      is_hoh = dplyr::case_when(
        relationship_to_ho_h == "Self (head of household)" ~ "Yes",
        relationship_to_ho_h == "Data not collected" ~ "Unknown",
        is.na(relationship_to_ho_h) ~ "Unknown",
        .default = "No"
      ),
      is_hoh_and_or_adult = dplyr::case_when(
        is_adult == "Yes" | is_hoh == "Yes" ~ "Yes",
        is_adult == "No" & is_hoh == "No" ~ "No",
        .default = "Unknown"
      )
    ) |>
    dplyr::select(
      dplyr::all_of(id_columns()),
      project_id,
      household_id,
      entry_date,
      age,
      is_adult,
      is_hoh,
      is_hoh_and_or_adult
    )
}


#' Keep the clients a data element is required for
#'
#' @description HMIS requires each data element for one of three client
#'   universes: all clients, adults, or heads of household and/or adults.
#'   Clients whose flag is `"Unknown"` are left out, because the report cannot
#'   tell whether the element was required for them.
#'
#' @param data (Data frame) Rows with the flags from [build_population()].
#' @param universe (String) One of `"all_clients"`, `"adults"`, or
#'   `"hoh_and_or_adult"`.
#'
#' @return (Data frame) The rows of `data` in the universe.
filter_universe <- function(data, universe) {
  switch(
    universe,
    all_clients = data,
    adults = dplyr::filter(data, is_adult == "Yes"),
    hoh_and_or_adult = dplyr::filter(data, is_hoh_and_or_adult == "Yes"),
    cli::cli_abort(
      c(
        "Unknown universe {.val {universe}}.",
        "i" = "Use one of {.val {c('all_clients', 'adults', 'hoh_and_or_adult')}}."
      )
    )
  )
}


#' Age in whole years on a date
#'
#' @param dob (Date) Dates of birth.
#' @param date (Date) Dates to measure age on, usually the entry date.
#'
#' @return (Numeric) Age in completed years; `NA` when `dob` is missing.
#' @noRd
compute_age <- function(dob, date) {
  lubridate::interval(
    start = dob,
    end = date
  ) %/%
    lubridate::years(1)
}


#' Compute the length of stay of the period's exits
#'
#' @description For each exit in the period, the days from the
#'   enrollment's entry date to the exit date, grouped into the bins of
#'   [length_of_stay_bins()]. Every exit in the population has a matching
#'   enrollment, so every exit has an entry date (exits without one are
#'   orphan records, see [check_orphan_records()]). An exit dated before
#'   its entry has no valid length and is left out.
#'
#' @param check_inputs (List) `check_inputs` from [filter_report_data()].
#' @param population (List) Output of [build_population()], usually
#'   filtered to one grantee.
#'
#' @return (Data frame) One row per exit with a valid length: the ID
#'   columns, `days` (Numeric), `bin` (Factor), and `entered_in_period`
#'   (Logical).
compute_length_of_stay <- function(check_inputs, population) {
  entry_keys <- enrollment_keys(data = population$entries)

  exits <- dplyr::distinct(
    check_inputs$exit_dates,
    dplyr::across(dplyr::all_of(id_columns())),
    .keep_all = TRUE
  )

  exits |>
    dplyr::mutate(
      days = as.numeric(exit_date - entry_date),
      entered_in_period = enrollment_keys(data = exits) %in% entry_keys
    ) |>
    dplyr::filter(days >= 0) |>
    dplyr::mutate(
      bin = bin_length_of_stay(
        entry_date = entry_date,
        exit_date = exit_date
      )
    ) |>
    dplyr::select(
      dplyr::all_of(id_columns()),
      days,
      bin,
      entered_in_period
    )
}


#' Bins for the length of stay
#'
#' @description Same-day exits get their own bin, because an entry and exit
#'   on the same day is often a data entry shortcut rather than a real
#'   stay. The other bins widen with the stay, as stays are skewed: most
#'   are short, a few run for years. Each bin includes its lower bound and
#'   excludes its upper one (a stay of exactly 3 months is in "3 to 6
#'   months"), which [plot_length_of_stay()] states in a chart note; the
#'   bounds are in [length_of_stay_bounds()].
#'
#' @return (Character) The bin labels, shortest first.
#' @noRd
length_of_stay_bins <- function() {
  c(
    "Same day",
    "1 day to 1 week",
    "1 week to 1 month",
    "1 to 3 months",
    "3 to 6 months",
    "6 to 12 months",
    "1 to 2 years",
    "2 years or more"
  )
}


#' Lower bounds of the length of stay bins
#'
#' @description The lower bound of every bin of [length_of_stay_bins()]
#'   after "Same day", as periods added to the entry date. Months and years
#'   are calendar ones, so "3 months" means the same day of the month three
#'   months later, not a fixed number of days.
#'
#' @return (List) `lubridate` periods, shortest first.
#' @noRd
length_of_stay_bounds <- function() {
  list(
    lubridate::days(1),
    lubridate::weeks(1),
    lubridate::period(1, units = "month"),
    lubridate::period(3, units = "month"),
    lubridate::period(6, units = "month"),
    lubridate::period(12, units = "month"),
    lubridate::period(24, units = "month")
  )
}


#' Bin stays by length
#'
#' @description Puts each stay in the bin of [length_of_stay_bins()] whose
#'   lower bound it reaches and whose upper bound it does not. A month added
#'   to the 31st ends on the last day of a shorter month (`%m+%`).
#'
#' @param entry_date (Date) Project start dates.
#' @param exit_date (Date) Exit dates, on or after `entry_date`.
#'
#' @return (Factor) One bin per stay, levels [length_of_stay_bins()].
#' @noRd
bin_length_of_stay <- function(entry_date, exit_date) {
  bounds_reached <- purrr::map(
    .x = length_of_stay_bounds(),
    .f = \(bound) exit_date >= lubridate::`%m+%`(entry_date, bound)
  ) |>
    purrr::reduce(.f = `+`, .init = 0L)

  factor(
    length_of_stay_bins()[bounds_reached + 1L],
    levels = length_of_stay_bins()
  )
}


#' Key that identifies an enrollment
#'
#' @param data (Data frame) Rows with the ID columns.
#'
#' @return (Character) One key per row.
#' @noRd
enrollment_keys <- function(data) {
  paste(
    data$enrollment_id,
    data$personal_id,
    data$organization_id,
    sep = "|"
  )
}
