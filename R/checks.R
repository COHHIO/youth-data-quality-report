#' Areas of the data quality checks, in report order
#'
#' @return (Character) Area names.
#' @noRd
check_areas <- function() {
  c(
    "Integrity",
    "Record match",
    "Race and Ethnicity",
    "SSN",
    "Date of Birth",
    "Relationship to Head of Household",
    "Income",
    "Benefits",
    "Health Insurance",
    "Services"
  )
}


#' Create one data quality check result
#'
#' @description Every check returns rows of the same shape, so one table
#'   feeds both the summary scorecard ([table_checks()]) and the pass/fail
#'   lists in the detail sections ([show_checks()]). A check passes when no
#'   record is affected.
#'
#' @param area (String) Report area, one of the areas in `check_areas()`.
#' @param check (String) Short name of the check, shown in the scorecard.
#' @param n_affected (Numeric) Records that fail the check.
#' @param n_total (Numeric) Records the check looked at, or `NA`.
#' @param pass_message (String) Message when the check passes. A
#'   [cli::pluralize()] template that may use `{n_affected}` and `{n_total}`.
#' @param fail_message (String) Message when the check fails, same rules.
#' @param element (String) Element ID or source the check belongs to, or
#'   `NA`.
#'
#' @return (Data frame) One row with `area`, `element`, `check`,
#'   `n_affected`, `n_total`, `status` (`"pass"` or `"fail"`), and `message`.
new_check <- function(
  area,
  check,
  n_affected,
  n_total,
  pass_message,
  fail_message,
  element = NA_character_
) {
  status <- if (n_affected == 0) "pass" else "fail"
  template <- if (status == "pass") pass_message else fail_message

  tibble::tibble(
    area = area,
    element = element,
    check = check,
    n_affected = n_affected,
    n_total = n_total,
    status = status,
    message = as.character(cli::pluralize(template))
  )
}


#' Run every data quality check
#'
#' @description Runs after the report has filtered the data to one grantee,
#'   so every count is that grantee's.
#'
#' @param report_data (List) Output of [filter_report_data()]; uses
#'   `population` and `check_inputs`.
#'
#' @return (Data frame) Rows from [new_check()], ordered by area.
run_checks <- function(report_data) {
  checks <- list(
    check_duplicate_enrollments,
    check_household_heads,
    check_duplicate_records,
    check_missing_records,
    check_orphan_records,
    check_ethnicity_consistency,
    check_ssn_consistency,
    check_age_range,
    check_hoh_age,
    check_any_source_consistency,
    check_services_provided
  ) |>
    purrr::map(function(check_function) {
      check_function(report_data = report_data)
    }) |>
    purrr::list_rbind()

  dplyr::arrange(checks, match(area, check_areas()))
}


#' Format check results as a Markdown list
#'
#' @param checks (Data frame) Output of [run_checks()].
#' @param area (String) Area to show.
#' @param element (String) Optional element or source to restrict to.
#'
#' @return (String) One line per check with a pass or fail mark, for a
#'   `results: asis` chunk. Empty when nothing matches.
show_checks <- function(checks, area, element = NULL) {
  area_value <- area
  rows <- dplyr::filter(checks, area == area_value)

  if (!is.null(element)) {
    element_value <- element
    rows <- dplyr::filter(rows, element %in% element_value)
  }

  marks <- dplyr::if_else(rows$status == "pass", "✅ ", "❌ ")
  paste0(marks, rows$message, collapse = "  \n")
}


#' Check for duplicated enrollment IDs
#'
#' @inheritParams run_checks
#'
#' @return (Data frame) One row from [new_check()].
check_duplicate_enrollments <- function(report_data) {
  entries <- report_data$population$entries
  n_affected <- entries |>
    dplyr::count(dplyr::pick(dplyr::all_of(id_columns()))) |>
    dplyr::filter(n > 1) |>
    nrow()
  n_total <- nrow(entries)

  new_check(
    area = "Integrity",
    check = "Duplicated enrollment IDs",
    n_affected = n_affected,
    n_total = n_total,
    pass_message = "There are no duplicated enrollment IDs.",
    fail_message = "{n_affected} enrollment ID{?s} {?appears/appear} more than once."
  )
}


#' Check that every household has exactly one head of household
#'
#' @inheritParams run_checks
#'
#' @return (Data frame) Two rows from [new_check()]: households with no
#'   head of household and households with more than one.
check_household_heads <- function(report_data) {
  households <- report_data$check_inputs$enrollment_client |>
    dplyr::summarise(
      n_hoh = sum(relationship_to_ho_h %in% "Self (head of household)"),
      .by = c(household_id, organization_id)
    )
  n_total <- nrow(households)
  n_without <- sum(households$n_hoh == 0)
  n_multiple <- sum(households$n_hoh > 1)

  dplyr::bind_rows(
    new_check(
      area = "Integrity",
      check = "Households with no head of household",
      n_affected = n_without,
      n_total = n_total,
      pass_message = "All households have a head of household.",
      fail_message = "{n_affected} household{?s} {?has/have} no head of household."
    ),
    new_check(
      area = "Integrity",
      check = "Households with more than one head of household",
      n_affected = n_multiple,
      n_total = n_total,
      pass_message = "No household has more than one head of household.",
      fail_message = "{n_affected} household{?s} {?has/have} more than one head of household."
    )
  )
}


#' Report duplicate data records dropped during preparation
#'
#' @description Where a file holds more than one record for the same
#'   enrollment and stage, [keep_latest_record()] keeps the latest. Counts
#'   only duplicates of the grantee's enrollments and exits in the period.
#'   One row per source, adding the entry and exit stages together.
#'
#' @inheritParams run_checks
#'
#' @return (Data frame) One row from [new_check()] per source.
check_duplicate_records <- function(report_data) {
  duplicates <- report_data$check_inputs$duplicates

  purrr::map(
    names(source_labels()),
    function(source) {
      label <- source_label(source = source)
      n_affected <- sum(duplicates$source == source)
      new_check(
        area = "Integrity",
        check = glue::glue("Duplicate {label} records"),
        n_affected = n_affected,
        n_total = NA_real_,
        pass_message = glue::glue("There are no duplicate {label} records."),
        fail_message = glue::glue(
          "{{n_affected}} duplicate {label} record{{?s}} {{?was/were}} ",
          "dropped, keeping the most recently updated."
        ),
        element = source
      )
    }
  ) |>
    purrr::list_rbind()
}


#' Check that every enrollment and exit has a program-specific record
#'
#' @inheritParams run_checks
#'
#' @return (Data frame) One row from [new_check()] per source and stage.
check_missing_records <- function(report_data) {
  counts <- report_data$check_inputs$record_match |>
    dplyr::summarise(
      n_affected = sum(!has_record),
      n_total = dplyr::n(),
      .by = c(source, stage)
    )

  purrr::pmap(
    counts,
    function(source, stage, n_affected, n_total) {
      label <- source_label(source = source)
      article <- if (stringr::str_detect(label, "^[aeiou]")) "an" else "a"
      population <- if (stage == "entry") "Enrollments" else "Exits"
      new_check(
        area = "Record match",
        check = glue::glue("{population} without {article} {label} record"),
        n_affected = n_affected,
        n_total = n_total,
        pass_message = glue::glue(
          "All {tolower(population)} have {article} {label} record."
        ),
        fail_message = glue::glue(
          "{{n_affected}} of {{n_total}} {tolower(population)} ",
          "{{cli::qty(n_affected)}}{{?is/are}} missing {article} {label} record."
        ),
        element = source
      )
    }
  ) |>
    purrr::list_rbind()
}


#' Check for records whose enrollment does not exist
#'
#' @description Orphan records cannot be attributed to a project, so they
#'   are only available in the "All Grantees" report. In grantee reports
#'   `check_inputs$orphan_records` is `NULL` and this returns no rows.
#'
#' @inheritParams run_checks
#'
#' @return (Data frame) Zero or two rows from [new_check()].
check_orphan_records <- function(report_data) {
  orphans <- report_data$check_inputs$orphan_records

  if (is.null(orphans)) {
    return(
      new_check(
        area = "Integrity",
        check = "",
        n_affected = 0,
        n_total = NA_real_,
        pass_message = "",
        fail_message = ""
      )[0, ]
    )
  }

  n_exits <- sum(orphans$source == "exit")
  n_records <- sum(orphans$source != "exit")

  dplyr::bind_rows(
    new_check(
      area = "Integrity",
      check = "Exits without an enrollment",
      n_affected = n_exits,
      n_total = NA_real_,
      pass_message = "All exits are associated with an enrollment.",
      fail_message = "{n_affected} exit{?s} {?is/are} not associated with an enrollment."
    ),
    new_check(
      area = "Record match",
      check = "Data records without an enrollment",
      n_affected = n_records,
      n_total = NA_real_,
      pass_message = "All program-specific data records updated in the period match an enrollment.",
      fail_message = "{n_affected} program-specific data record{?s} updated in the period {?does/do} not match an enrollment."
    )
  )
}


#' Check race and ethnicity selections
#'
#' @description *Data not collected* should never be selected together with
#'   a valid race or ethnicity.
#'
#' @inheritParams run_checks
#'
#' @return (Data frame) One row from [new_check()].
check_ethnicity_consistency <- function(report_data) {
  ethnicity <- report_data$check_inputs$ethnicity
  n_affected <- sum(ethnicity$n_missing > 0 & ethnicity$n_ethnicities > 0)

  new_check(
    area = "Race and Ethnicity",
    check = "Data not collected selected with other values",
    n_affected = n_affected,
    n_total = nrow(ethnicity),
    pass_message = "No records have Data not collected alongside other race and ethnicity values.",
    fail_message = "{n_affected} record{?s} {?has/have} Data not collected alongside other race and ethnicity values.",
    element = "race_and_ethnicity"
  )
}


#' Check SSN data quality against the SSN recorded
#'
#' @description A *Full SSN reported* needs nine digits, and a
#'   non-response needs no digits.
#'
#' @inheritParams run_checks
#'
#' @return (Data frame) One row from [new_check()].
check_ssn_consistency <- function(report_data) {
  clients <- report_data$check_inputs$enrollment_client
  inconsistent <- (clients$ssn_data_quality %in%
    "Full SSN reported" &
    clients$ssn_length != "9 Digits") |
    (clients$ssn_data_quality %in%
      standard_non_response_values() &
      clients$ssn_length != "No Digits")
  n_affected <- sum(inconsistent)

  new_check(
    area = "SSN",
    check = "SSN data quality does not match the SSN recorded",
    n_affected = n_affected,
    n_total = nrow(clients),
    pass_message = "SSN data quality matches the SSN recorded for all enrollments.",
    fail_message = "{n_affected} enrollment{?s} {?has/have} an SSN data quality that does not match the SSN recorded.",
    element = "ssn"
  )
}


#' Check for implausible ages
#'
#' @inheritParams run_checks
#'
#' @return (Data frame) One row from [new_check()].
check_age_range <- function(report_data) {
  ages <- report_data$check_inputs$enrollment_client$age
  n_affected <- sum(!is.na(ages) & (ages < 0 | ages > 100))

  new_check(
    area = "Date of Birth",
    check = "Age below 0 or above 100",
    n_affected = n_affected,
    n_total = sum(!is.na(ages)),
    pass_message = "All ages at entry are between 0 and 100.",
    fail_message = "{n_affected} client{?s} {?has/have} an age at entry below 0 or above 100.",
    element = "date_of_birth"
  )
}


#' Check for very young heads of household
#'
#' @inheritParams run_checks
#'
#' @return (Data frame) One row from [new_check()].
check_hoh_age <- function(report_data) {
  heads <- report_data$check_inputs$enrollment_client |>
    dplyr::filter(relationship_to_ho_h %in% "Self (head of household)")
  n_affected <- sum(heads$age < 14, na.rm = TRUE)

  new_check(
    area = "Relationship to Head of Household",
    check = "Heads of household younger than 14",
    n_affected = n_affected,
    n_total = nrow(heads),
    pass_message = "No head of household is younger than 14.",
    fail_message = "{n_affected} head{?s} of household {?is/are} younger than 14.",
    element = "relationship_to_ho_h"
  )
}


#' Check "any source" answers against the individual sources
#'
#' @description For income, non-cash benefits, and health insurance, at
#'   entry and exit: "Yes" needs at least one source selected and "No" needs
#'   none. For income, "Yes" also needs a total monthly income and "No"
#'   needs none.
#'
#' @inheritParams run_checks
#'
#' @return (Data frame) Rows from [new_check()]: 4 per stage for income and
#'   2 per stage for benefits and health insurance.
check_any_source_consistency <- function(report_data) {
  any_source <- report_data$check_inputs$any_source

  # fmt: skip
  rules <- tibble::tribble(
    ~area,              ~answer, ~flag,                          ~flag_value, ~description,
    "Income",           "Yes",   "selected_one_or_more_sources", "No",        "but no source selected",
    "Income",           "No",    "selected_one_or_more_sources", "Yes",       "but a source selected",
    "Income",           "Yes",   "has_total_monthly_income",     "No",        "but no total monthly income",
    "Income",           "No",    "has_total_monthly_income",     "Yes",       "but a total monthly income",
    "Benefits",         "Yes",   "selected_one_or_more_sources", "No",        "but no source selected",
    "Benefits",         "No",    "selected_one_or_more_sources", "Yes",       "but a source selected",
    "Health Insurance", "Yes",   "selected_one_or_more_sources", "No",        "but no source selected",
    "Health Insurance", "No",    "selected_one_or_more_sources", "Yes",       "but a source selected"
  ) |>
    tidyr::expand_grid(stage = c("entry", "exit"))

  purrr::pmap(
    rules,
    function(area, answer, flag, flag_value, description, stage) {
      area_value <- area
      stage_value <- stage
      rows <- dplyr::filter(
        any_source,
        area == area_value,
        stage == stage_value
      )
      n_affected <- sum(
        rows$any_source %in% answer & rows[[flag]] %in% flag_value
      )
      subject <- tolower(area)
      new_check(
        area = area,
        check = glue::glue(
          "Any source {answer} {description} ({stage})"
        ),
        n_affected = n_affected,
        n_total = nrow(rows),
        pass_message = glue::glue(
          "No clients at {stage} answered {answer} to {subject} from any ",
          "source {description}."
        ),
        fail_message = glue::glue(
          "{{n_affected}} client{{?s}} at {stage} answered {answer} to ",
          "{subject} from any source {description}."
        ),
        element = paste0(
          c(
            Income = "income",
            Benefits = "benefits",
            `Health Insurance` = "insurance"
          )[[area]],
          "_from_any_source"
        )
      )
    }
  ) |>
    purrr::list_rbind()
}


#' Check that heads of household and/or adults received a service
#'
#' @inheritParams run_checks
#'
#' @return (Data frame) One row from [new_check()] per stage.
check_services_provided <- function(report_data) {
  services <- report_data$check_inputs$services

  purrr::map(
    c("entry", "exit"),
    function(stage_value) {
      rows <- dplyr::filter(services, stage == stage_value)
      n_affected <- sum(rows$has_service == "No")
      population <- if (stage_value == "entry") {
        "enrollments"
      } else {
        "exits"
      }
      new_check(
        area = "Services",
        check = glue::glue(
          "Heads of household and/or adults without a service ({stage_value})"
        ),
        n_affected = n_affected,
        n_total = nrow(rows),
        pass_message = glue::glue(
          "All heads of household and/or adults in {population} were ",
          "provided at least one service."
        ),
        fail_message = glue::glue(
          "{{n_affected}} of {{n_total}} heads of household and/or adults ",
          "in {population} {{cli::qty(n_affected)}}{{?was/were}} not ",
          "provided any service."
        )
      )
    }
  ) |>
    purrr::list_rbind()
}


#' Labels of the data sources in check messages
#'
#' @return (Character) Labels naming each record type and its HMIS file,
#'   named by source (see [build_sources()]).
#' @noRd
source_labels <- function() {
  c(
    enrollment_client = "enrollment (Enrollment.csv)",
    ethnicity = "race and ethnicity (Client.csv)",
    exit = "exit (Exit.csv)",
    income = "income (IncomeBenefits.csv)",
    benefits = "benefits and insurance (IncomeBenefits.csv)",
    disabilities = "disability (Disabilities.csv)",
    domestic_violence = "domestic violence (HealthAndDV.csv)",
    education = "education (EmploymentEducation.csv)",
    employment = "employment (EmploymentEducation.csv)",
    health = "health status (HealthAndDV.csv)"
  )
}


#' Describe a data source in check messages
#'
#' @param source (String) Source name from [build_sources()].
#'
#' @return (String) A label naming the record type and its HMIS file.
#' @noRd
source_label <- function(source) {
  source_labels()[[source]]
}
