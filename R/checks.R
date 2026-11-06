#' Areas of the data quality checks, in report order
#'
#' @return (Character) Area names.
#' @noRd
check_areas <- function() {
  c(
    "Integrity",
    "Exits",
    "Orphan records",
    "Missing records",
    "Race and Ethnicity",
    "SSN",
    "Date of Birth",
    "Relationship to Head of Household",
    "Income",
    "Benefits",
    "Health Insurance",
    "Pregnancy Status",
    "Safe and Appropriate Exit",
    "Services"
  )
}


#' Create one data quality check result
#'
#' @description Every check returns rows of the same shape, so one table
#'   feeds every check table ([table_checks()]). A check passes when
#'   no record is affected. A check run at both project start and project
#'   exit returns one row per stage under the same name, so the check table
#'   shows it as one row with a column per stage; the name must therefore
#'   explain the check without the stage.
#'
#' @param area (String) Report area, one of the areas in `check_areas()`.
#' @param check (String) Plain-language name of the check, shown as its row
#'   in the check table.
#' @param n_affected (Numeric) Records that fail the check.
#' @param n_total (Numeric) Records the check looked at, or `NA`.
#' @param element (String) Element ID or source the check belongs to, or
#'   `NA`.
#' @param stage (String) `"entry"` or `"exit"` for a check run per stage,
#'   or `NA`.
#'
#' @return (Data frame) One row with `area`, `element`, `stage`, `check`,
#'   `n_affected`, `n_total`, and `status` (`"pass"` or `"fail"`).
new_check <- function(
  area,
  check,
  n_affected,
  n_total,
  element = NA_character_,
  stage = NA_character_
) {
  tibble::tibble(
    area = area,
    element = element,
    stage = stage,
    check = as.character(check),
    n_affected = n_affected,
    n_total = n_total,
    status = if (n_affected == 0) "pass" else "fail"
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
    check_exit_dates,
    check_orphan_records,
    check_missing_records,
    check_ethnicity_consistency,
    check_ssn_consistency,
    check_age_range,
    check_hoh_age,
    check_any_source_consistency,
    check_pregnancy_sex,
    check_safe_exit_destination,
    check_services_provided,
    check_services_outside_enrollment
  ) |>
    purrr::map(function(check_function) {
      check_function(report_data = report_data)
    }) |>
    purrr::list_rbind()

  dplyr::arrange(checks, match(area, check_areas()))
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
    n_total = n_total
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
      n_total = n_total
    ),
    new_check(
      area = "Integrity",
      check = "Households with more than one head of household",
      n_affected = n_multiple,
      n_total = n_total
    )
  )
}


#' Check for exits dated before their enrollment's entry
#'
#' @description Shown with the exits paragraph of the report introduction,
#'   in the *Data Quality Checks on Exits* table.
#'
#' @inheritParams run_checks
#'
#' @return (Data frame) One row from [new_check()].
check_exit_dates <- function(report_data) {
  exit_dates <- report_data$check_inputs$exit_dates

  new_check(
    area = "Exits",
    check = "Exits dated before the enrollment's entry date",
    n_affected = sum(exit_dates$exit_date < exit_dates$entry_date),
    n_total = nrow(exit_dates)
  )
}


#' Check for records whose enrollment does not exist
#'
#' @description Orphan records cannot be attributed to a project, so they
#'   are only available in the "All Grantees" report. In grantee reports
#'   `check_inputs$orphan_records` is `NULL` and this returns no rows. The
#'   exits row joins the other exit checks (area `"Exits"`); the
#'   program-specific records row has its own area, `"Orphan records"`.
#'
#' @inheritParams run_checks
#'
#' @return (Data frame) Zero or two rows from [new_check()].
check_orphan_records <- function(report_data) {
  orphans <- report_data$check_inputs$orphan_records

  if (is.null(orphans)) {
    return(
      new_check(
        area = "Exits",
        check = "",
        n_affected = 0,
        n_total = NA_real_
      )[0, ]
    )
  }

  n_exits <- sum(orphans$source == "exit")
  n_records <- sum(orphans$source != "exit")

  dplyr::bind_rows(
    new_check(
      area = "Exits",
      check = "Exits without an enrollment",
      n_affected = n_exits,
      n_total = NA_real_
    ),
    new_check(
      area = "Orphan records",
      check = "Program-specific data records without an enrollment",
      n_affected = n_records,
      n_total = NA_real_
    )
  )
}


#' Check for required clients with no record in a program-specific file
#'
#' @description One row per file and stage, in the *Data Quality Checks on
#'   Program-Specific Records* table of the Program Specific Data Elements
#'   introduction. The clients counted are already in the *Data not
#'   collected* counts of the file's response tables; this shows how many
#'   had no record at all, meaning the whole assessment was not entered,
#'   as opposed to a record with an answer left blank.
#'
#' @inheritParams run_checks
#'
#' @return (Data frame) Rows from [new_check()], one per file and stage.
check_missing_records <- function(report_data) {
  missing_records <- report_data$check_inputs$missing_records

  missing_records |>
    dplyr::summarise(
      n_affected = sum(!has_record),
      n_total = dplyr::n(),
      .by = c(file, stage)
    ) |>
    purrr::pmap(function(file, stage, n_affected, n_total) {
      new_check(
        area = "Missing records",
        check = glue::glue("Required clients with no record in {file}"),
        n_affected = n_affected,
        n_total = n_total,
        element = file,
        stage = stage
      )
    }) |>
    purrr::list_rbind()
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
    check = "Data not collected selected alongside other values",
    n_affected = n_affected,
    n_total = nrow(ethnicity),
    element = "race_and_ethnicity"
  )
}


#' Check SSN data quality against the SSN recorded
#'
#' @description Each SSN Data Quality value expects a number of digits
#'   (see [ssn_expected_length()]); the same mismatches are highlighted in
#'   [table_ssn_length()].
#'
#' @inheritParams run_checks
#'
#' @return (Data frame) One row from [new_check()].
check_ssn_consistency <- function(report_data) {
  clients <- report_data$check_inputs$enrollment_client
  expected <- ssn_expected_length()[clients$ssn_data_quality]
  inconsistent <- !is.na(expected) & clients$ssn_length != expected
  n_affected <- sum(inconsistent)

  new_check(
    area = "SSN",
    check = "SSN Data Quality Status does not match the expected SSN Length",
    n_affected = n_affected,
    n_total = nrow(clients),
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
  n_affected <- sum(!is.na(ages) & (ages < 0 | ages > 90))

  new_check(
    area = "Date of Birth",
    check = "Age at entry below 0 or above 90",
    n_affected = n_affected,
    n_total = sum(!is.na(ages)),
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
    "Income",           "Yes",   "selected_one_or_more_sources", "No",        "but no source is selected",
    "Income",           "No",    "selected_one_or_more_sources", "Yes",       "but a source is selected",
    "Income",           "Yes",   "has_total_monthly_income",     "No",        "but no total monthly income is recorded",
    "Income",           "No",    "has_total_monthly_income",     "Yes",       "but a total monthly income is recorded",
    "Benefits",         "Yes",   "selected_one_or_more_sources", "No",        "but no source is selected",
    "Benefits",         "No",    "selected_one_or_more_sources", "Yes",       "but a source is selected",
    "Health Insurance", "Yes",   "selected_one_or_more_sources", "No",        "but no source is selected",
    "Health Insurance", "No",    "selected_one_or_more_sources", "Yes",       "but a source is selected"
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
      subject <- c(
        Income = "Income from any source",
        Benefits = "Non-cash benefits from any source",
        `Health Insurance` = "Covered by health insurance"
      )[[area]]
      new_check(
        area = area,
        check = glue::glue('{subject} is "{answer}" {description}'),
        n_affected = n_affected,
        n_total = nrow(rows),
        stage = stage,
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


#' Check that pregnant clients are not recorded as male
#'
#' @description Compares *Pregnancy Status* (`HealthAndDV.csv`) with *Sex*
#'   (`Client.csv`) for the heads of household and/or adults required to
#'   answer at each stage. A "Yes" with sex *Male* means one of the two
#'   answers is wrong.
#'
#' @inheritParams run_checks
#'
#' @return (Data frame) One row from [new_check()] per stage.
check_pregnancy_sex <- function(report_data) {
  pregnancy <- report_data$check_inputs$pregnancy

  purrr::map(
    c("entry", "exit"),
    function(stage_value) {
      rows <- dplyr::filter(pregnancy, stage == stage_value)
      new_check(
        area = "Pregnancy Status",
        check = 'Pregnancy status is "Yes" but sex is Male',
        n_affected = sum(
          rows$pregnancy_status %in% "Yes" & rows$sex %in% "Male"
        ),
        n_total = nrow(rows),
        element = "pregnancy_status",
        stage = stage_value
      )
    }
  ) |>
    purrr::list_rbind()
}


#' Check that exits judged safe did not go to homelessness
#'
#' @description A destination in [homeless_destinations()] is not a safe
#'   and appropriate exit, so a "Yes" from the client or the worker
#'   contradicts the destination recorded. Counts the heads of household
#'   and/or adults who exited, the universe of both questions.
#'
#' @inheritParams run_checks
#'
#' @return (Data frame) Two rows from [new_check()] at exit, one for the
#'   client's answer and one for the worker's.
check_safe_exit_destination <- function(report_data) {
  safe_exit <- report_data$check_inputs$safe_exit
  is_homeless <- safe_exit$destination %in% homeless_destinations()

  purrr::map2(
    c("destination_safe_client", "destination_safe_worker"),
    c("Client", "Worker"),
    function(column, who) {
      new_check(
        area = "Safe and Appropriate Exit",
        check = glue::glue(
          "{who} says the exit is safe but the destination is homeless"
        ),
        n_affected = sum(is_homeless & safe_exit[[column]] %in% "Yes"),
        n_total = nrow(safe_exit),
        element = column,
        stage = "exit"
      )
    }
  ) |>
    purrr::list_rbind()
}


#' Check that heads of household and/or adults received a service
#'
#' @description Only services dated during the enrollment count (see
#'   [build_services_input()]).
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
      new_check(
        area = "Services",
        check = "Heads of household and/or adults without a service during the enrollment",
        n_affected = n_affected,
        n_total = nrow(rows),
        stage = stage_value
      )
    }
  ) |>
    purrr::list_rbind()
}


#' Check for services dated outside the enrollment
#'
#' @description Counts the heads of household and/or adults with at least
#'   one service dated before their entry date or after their exit date
#'   (see [build_services_input()]).
#'
#' @inheritParams run_checks
#'
#' @return (Data frame) One row from [new_check()] per stage.
check_services_outside_enrollment <- function(report_data) {
  services <- report_data$check_inputs$services

  purrr::map(
    c("entry", "exit"),
    function(stage_value) {
      rows <- dplyr::filter(services, stage == stage_value)
      new_check(
        area = "Services",
        check = "Heads of household and/or adults with a service dated outside the enrollment",
        n_affected = sum(rows$n_before_entry + rows$n_after_exit > 0),
        n_total = nrow(rows),
        stage = stage_value
      )
    }
  ) |>
    purrr::list_rbind()
}
