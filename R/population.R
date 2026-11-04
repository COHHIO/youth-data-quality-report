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
  lubridate::time_length(
    difftime(date, dob),
    unit = "years"
  ) |>
    floor()
}
