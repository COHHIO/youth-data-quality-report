#' Prepare every data element source
#'
#' @description Each source is one table that [build_responses()] joins to
#'   the population. Every source has one row per enrollment and stage, keyed
#'   by [id_columns()] plus `stage` (`"entry"` or `"exit"`), so that a left
#'   join from the population never multiplies rows. The per-file special
#'   handling lives in the `prep_*()` functions.
#'
#' @param dm (List) Data model from `ryha::create_dm()`.
#' @param population (List) Output of [build_population()].
#'
#' @return (List) Named list of data frames: `enrollment_client`,
#'   `ethnicity`, `disabilities`, `exit`, `income`, `benefits`, `education`,
#'   `employment`, `health`, and `domestic_violence`. Each carries an
#'   `n_duplicates` attribute (see [keep_latest_record()]).
build_sources <- function(dm, population) {
  list(
    enrollment_client = prep_enrollment_client(dm = dm),
    ethnicity = prep_ethnicity(
      dm = dm,
      entries = population$entries
    ),
    disabilities = prep_disabilities(dm = dm),
    exit = prep_exit(dm = dm),
    income = prep_program_specific(data = dm$income),
    benefits = prep_program_specific(data = dm$benefits),
    education = prep_program_specific(data = dm$education),
    employment = prep_program_specific(data = dm$employment),
    health = prep_program_specific(data = dm$health),
    domestic_violence = prep_program_specific(data = dm$domestic_violence)
  )
}


#' Keep one record per key, the most recently updated
#'
#' @description HMIS exports occasionally hold more than one record for the
#'   same enrollment and collection stage. The report keeps the latest by
#'   `date_updated` (the files carry no information date) and records how
#'   many were dropped, so the duplicates surface as a check rather than
#'   being silently hidden.
#'
#' @param data (Data frame) A source with a `stage` column and, optionally,
#'   `date_updated`.
#' @param by (Character) Columns that identify one record.
#'
#' @return (Data frame) `data` with one row per `by`. Its `n_duplicates`
#'   attribute is a named integer vector, `entry` and `exit`, of the rows
#'   dropped per stage, and its `dropped` attribute holds the ID columns and
#'   `stage` of each dropped row, so the duplicates can be attributed to a
#'   project and period in [build_check_inputs()].
keep_latest_record <- function(data, by) {
  if ("date_updated" %in% names(data)) {
    data <- dplyr::arrange(data, dplyr::desc(date_updated))
  }

  is_duplicate <- duplicated(dplyr::select(data, dplyr::all_of(by)))
  latest <- data[!is_duplicate, ]

  n_duplicates <- purrr::map_int(
    c(entry = "entry", exit = "exit"),
    function(stage_value) {
      sum(data$stage == stage_value) - sum(latest$stage == stage_value)
    }
  )

  attr(latest, "n_duplicates") <- n_duplicates
  attr(latest, "dropped") <- data[is_duplicate, ] |>
    dplyr::select(dplyr::all_of(id_columns()), stage)
  latest
}


#' Map HMIS collection stages to report stages
#'
#' @description Only the project start and project exit records are in
#'   scope. Updates and annual assessments are dropped here, so they can
#'   never be counted as entry or exit responses.
#'
#' @param data (Data frame) A program-specific file with
#'   `data_collection_stage`.
#'
#' @return (Data frame) `data` restricted to start and exit records, with a
#'   `stage` column of `"entry"` or `"exit"`.
#' @noRd
map_collection_stage <- function(data) {
  data |>
    dplyr::mutate(
      stage = dplyr::case_when(
        data_collection_stage == "Project start" ~ "entry",
        data_collection_stage == "Project exit" ~ "exit",
        .default = NA_character_
      )
    ) |>
    dplyr::filter(!is.na(stage))
}


#' Prepare a program-specific data file
#'
#' @description Used for the files whose data elements need no special
#'   handling beyond the stage mapping: income, benefits (which also holds
#'   health insurance), education, employment, health, and domestic violence.
#'
#' @param data (Data frame) A program-specific `dm` table.
#'
#' @return (Data frame) One row per enrollment and stage. See
#'   [keep_latest_record()] for the `n_duplicates` attribute.
prep_program_specific <- function(data) {
  data |>
    map_collection_stage() |>
    keep_latest_record(by = c(id_columns(), "stage"))
}


#' Prepare the enrollment and client data
#'
#' @description Joins each enrollment to its client record. The universal
#'   data elements (SSN, date of birth, veteran status, relationship to head
#'   of household, living situation at entry) and some RHY elements live
#'   here. All are collected at entry.
#'
#'   Adds `age` at entry, `age_grouped` (`"Data not collected"` when the date
#'   of birth is missing, which is the date of birth response status), and
#'   `ssn_length`, which is cross-checked against `ssn_data_quality`. The SSN
#'   is stored hashed at four characters per digit.
#'
#' @inheritParams build_sources
#'
#' @return (Data frame) One row per enrollment, `stage` `"entry"`.
prep_enrollment_client <- function(dm) {
  dm$enrollment |>
    dplyr::left_join(
      y = dm$client |>
        dplyr::select(
          personal_id,
          organization_id,
          dob,
          ssn,
          ssn_data_quality,
          veteran_status
        ),
      by = c("personal_id", "organization_id")
    ) |>
    dplyr::mutate(
      stage = "entry",
      age = compute_age(
        dob = dob,
        date = as.Date(entry_date)
      ),
      age_grouped = dplyr::case_when(
        age >= 25 ~ "25+",
        age >= 18 ~ "18-24",
        age >= 14 ~ "14-17",
        age >= 6 ~ "6-13",
        age >= 0 ~ "0-5",
        .default = "Data not collected"
      ),
      ssn_length = dplyr::case_when(
        is.na(ssn) | ssn == "Data not collected" ~ "No Digits",
        stringr::str_length(ssn) / 4 == 9 ~ "9 Digits",
        .default = "1 to 8 Digits"
      )
    ) |>
    keep_latest_record(by = c(id_columns(), "stage"))
}


#' Prepare race and ethnicity selections
#'
#' @description Race and ethnicity is a multi-select recorded per client,
#'   not per enrollment. Selections are counted per client and attached to
#'   each entry in the period. A client has a valid response when at least
#'   one selection is not *Data not collected*. Clients with no ethnicity
#'   record at all are left out, so they appear as a missing data record.
#'
#' @inheritParams build_sources
#' @param entries (Data frame) `entries` from [build_population()].
#'
#' @return (Data frame) One row per entry with `n_ethnicities`, `n_missing`,
#'   and `has_valid_selection`, `stage` `"entry"`.
prep_ethnicity <- function(dm, entries) {
  selections <- dm$ethnicity |>
    dplyr::mutate(ethnicity = as.character(ethnicity)) |>
    dplyr::summarise(
      n_ethnicities = sum(ethnicity != "Data not collected"),
      n_missing = sum(ethnicity == "Data not collected"),
      .by = c(personal_id, organization_id)
    )

  entries |>
    dplyr::select(dplyr::all_of(id_columns())) |>
    dplyr::inner_join(
      y = selections,
      by = c("personal_id", "organization_id")
    ) |>
    dplyr::mutate(
      stage = "entry",
      has_valid_selection = dplyr::if_else(
        n_ethnicities > 0,
        response_label(),
        "Data not collected"
      )
    ) |>
    keep_latest_record(by = c(id_columns(), "stage"))
}


#' Prepare health conditions and disabilities
#'
#' @description `Disabilities.csv` holds one row per disability type. It is
#'   reshaped to one column per type, and a type with no row for an
#'   enrollment that has other disability rows is filled with *Data not
#'   collected*, as in the report before the refactor. Enrollments with no
#'   disability rows at all are left out, so they appear as a missing data
#'   record.
#'
#' @inheritParams build_sources
#'
#' @return (Data frame) One row per enrollment and stage with one column
#'   per disability type.
prep_disabilities <- function(dm) {
  disability_columns <- tibble::tribble(
    ~disability_type           , ~column                    ,
    "Physical Disability"      , "physical_disability"      ,
    "Developmental Disability" , "developmental_disability" ,
    "Chronic Health Condition" , "chronic_health_condition" ,
    "HIV/AIDS"                 , "hiv_aids"                 ,
    "Mental Health Disorder"   , "mental_health_disorder"   ,
    "Substance Use Disorder"   , "substance_use_disorder"
  )

  latest <- dm$disabilities |>
    dplyr::distinct() |>
    map_collection_stage() |>
    keep_latest_record(by = c(id_columns(), "stage", "disability_type"))

  wide <- latest |>
    dplyr::mutate(disability_type = as.character(disability_type)) |>
    dplyr::inner_join(
      y = disability_columns,
      by = "disability_type"
    ) |>
    dplyr::mutate(disability_response = as.character(disability_response)) |>
    dplyr::select(
      dplyr::all_of(id_columns()),
      stage,
      column,
      disability_response
    ) |>
    tidyr::pivot_wider(
      names_from = column,
      values_from = disability_response
    )

  missing_columns <- setdiff(disability_columns$column, names(wide))
  for (column in missing_columns) {
    wide[[column]] <- NA_character_
  }

  wide <- wide |>
    dplyr::mutate(
      dplyr::across(
        .cols = dplyr::all_of(disability_columns$column),
        .fns = function(response) {
          dplyr::coalesce(response, "Data not collected")
        }
      )
    )

  attr(wide, "n_duplicates") <- attr(latest, "n_duplicates")
  attr(wide, "dropped") <- attr(latest, "dropped")
  wide
}


#' Prepare the exit data
#'
#' @description Adds `experienced_labor_exploitation`, the gate for *Coerced
#'   to Continue Work*: that question is asked when the client reported
#'   workplace violence threats or a workplace promise difference.
#'
#' @inheritParams build_sources
#'
#' @return (Data frame) One row per exit, `stage` `"exit"`.
prep_exit <- function(dm) {
  dm$exit |>
    dplyr::mutate(
      stage = "exit",
      experienced_labor_exploitation = dplyr::if_else(
        as.character(work_place_violence_threats) %in%
          "Yes" |
          as.character(workplace_promise_difference) %in% "Yes",
        "Yes",
        "No"
      )
    ) |>
    keep_latest_record(by = c(id_columns(), "stage"))
}
