#' Reporting period used by the test fixture
#'
#' @return (List) `start` and `end` dates.
#' @noRd
make_fixture_period <- function() {
  list(
    start = as.Date("2026-07-01"),
    end = as.Date("2026-09-30")
  )
}


#' Fill columns that a fixture table does not set
#'
#' @param data (Data frame) A fixture table.
#' @param columns (Character) Columns to add with `value` when absent.
#' @param value (Any) The fill value.
#'
#' @return (Data frame) `data` with every column in `columns`.
#' @noRd
fill_fixture_columns <- function(data, columns, value) {
  missing_columns <- setdiff(columns, names(data))
  for (column in missing_columns) {
    data[[column]] <- value
  }
  data
}


#' Build a small `dm` for tests
#'
#' @description A hand-made stand-in for `ryha::create_dm()`, with five
#'   clients and four projects. Every value is chosen so that the tests can
#'   assert exact counts; the plan's "Shared test fixture" section lists the
#'   intent of each row.
#'
#' @return (List) Named list of tibbles, one per `dm` table.
#' @noRd
make_fixture_dm <- function() {
  income_sources <- c(
    "earned",
    "unemployment",
    "ssi",
    "ssdi",
    "va_disability_service",
    "va_disability_non_service",
    "private_disability",
    "workers_comp",
    "tanf",
    "ga",
    "soc_sec_retirement",
    "pension",
    "child_support",
    "alimony",
    "other_income_source"
  )
  benefits_sources <- c(
    "snap",
    "wic",
    "tanf_child_care",
    "tanf_transportation",
    "other_tanf",
    "other_benefits_source",
    "medicaid",
    "medicare",
    "schip",
    "vha_services",
    "employer_provided",
    "cobra",
    "private_pay",
    "state_health_ins",
    "indian_health_services",
    "other_insurance"
  )

  project <- tibble::tribble(
    ~project_id , ~project_name ,
    1L          , "Project A"   ,
    2L          , "Project B"   ,
    3L          , "Project C"   ,
    4L          , "Project D"
  )

  client <- tibble::tribble(
    ~personal_id , ~organization_id , ~dob                  , ~ssn                 , ~ssn_data_quality                     , ~veteran_status      , ~sex                           ,
    "P1"         , 10L              , as.Date("2000-01-01") , strrep("a", 36)      , "Full SSN reported"                   , "No"                 , "Female"                       ,
    "P2"         , 10L              , as.Date("2015-01-01") , "Data not collected" , "Full SSN reported"                   , "Data not collected" , "Male"                         ,
    "P3"         , 20L              , as.Date("2010-01-01") , strrep("a", 20)      , "Approximate or partial SSN reported" , "Data not collected" , "Client prefers not to answer" ,
    "P4"         , 10L              , as.Date("1990-01-01") , strrep("a", 36)      , "Full SSN reported"                   , "No"                 , "Male"                         ,
    "P5"         , 10L              , as.Date(NA)           , "Data not collected" , "Data not collected"                  , "Data not collected" , "Data not collected"
  ) |>
    dplyr::mutate(date_updated = as.Date("2026-01-01"))

  enrollment <- tibble::tribble(
    ~enrollment_id , ~personal_id , ~organization_id , ~project_id , ~entry_date           , ~household_id , ~relationship_to_ho_h      , ~living_situation    ,
    "E1"           , "P1"         , 10L              , 1L          , as.Date("2026-07-05") , "H1"          , "Self (head of household)" , "Rental"             ,
    "E2"           , "P2"         , 10L              , 1L          , as.Date("2026-07-10") , "H1"          , "Child"                    , "Data not collected" ,
    "E3"           , "P3"         , 20L              , 2L          , as.Date("2026-08-01") , "H2"          , "Self (head of household)" , "Data not collected" ,
    "E4"           , "P4"         , 10L              , 1L          , as.Date("2026-05-01") , "H3"          , "Self (head of household)" , "Rental"             ,
    "E5"           , "P5"         , 10L              , 3L          , as.Date("2026-09-01") , "H4"          , "Data not collected"       , "Data not collected" ,
    "E7"           , "P4"         , 10L              , 4L          , as.Date("2025-01-01") , "H5"          , "Self (head of household)" , "Rental"
  ) |>
    dplyr::mutate(
      referral_source = "Self",
      former_ward_child_welfare = "No",
      former_ward_juvenile_justice = "No",
      date_updated = entry_date
    )

  exit <- tibble::tribble(
    ~enrollment_id , ~personal_id , ~organization_id , ~exit_date            , ~destination ,
    "E4"           , "P4"         , 10L              , as.Date("2026-07-20") , "Rental"     ,
    "E1"           , "P1"         , 10L              , as.Date("2026-10-15") , "Rental"     ,
    "E9"           , "P9"         , 10L              , as.Date("2026-08-15") , "Rental"
  ) |>
    dplyr::mutate(
      project_completion_status = "Completed project",
      exchange_for_sex = c("Yes", "No", "No"),
      count_of_exchange_for_sex = c("Data not collected", NA, NA),
      asked_or_forced_to_exchange_for_sex = c("No", NA, NA),
      work_place_violence_threats = "No",
      workplace_promise_difference = c("Yes", "No", "No"),
      coerced_to_continue_work = c("Data not collected", NA, NA),
      counseling_received = "Yes",
      destination_safe_client = "Yes",
      destination_safe_worker = "Yes",
      date_updated = exit_date
    )

  income <- tibble::tribble(
    ~enrollment_id , ~personal_id , ~organization_id , ~data_collection_stage , ~income_from_any_source , ~total_monthly_income , ~date_updated         ,
    "E1"           , "P1"         , 10L              , "Project start"        , "Yes"                   ,                     0 , as.Date("2026-07-05") ,
    "E1"           , "P1"         , 10L              , "Project start"        , "Yes"                   ,                     0 , as.Date("2026-07-06") ,
    "E4"           , "P4"         , 10L              , "Project exit"         , "Data not collected"    ,                     0 , as.Date("2026-07-20") ,
    "E1"           , "P1"         , 10L              , "Project update"       , "Yes"                   ,                     0 , as.Date("2026-08-01") ,
    "E8"           , "P8"         , 10L              , "Project start"        , "Yes"                   ,                   100 , as.Date("2026-08-01")
  ) |>
    fill_fixture_columns(columns = income_sources, value = "No")

  benefits <- tibble::tribble(
    ~enrollment_id , ~personal_id , ~organization_id , ~data_collection_stage , ~benefits_from_any_source , ~snap , ~insurance_from_any_source , ~medicaid ,
    "E1"           , "P1"         , 10L              , "Project start"        , "No"                      , "Yes" , "Yes"                      , "Yes"     ,
    "E2"           , "P2"         , 10L              , "Project start"        , "No"                      , "No"  , "Data not collected"       , "No"
  ) |>
    dplyr::mutate(date_updated = as.Date("2026-07-10")) |>
    fill_fixture_columns(columns = benefits_sources, value = "No")

  disabilities <- tibble::tribble(
    ~enrollment_id , ~personal_id , ~organization_id , ~data_collection_stage , ~disability_type      , ~disability_response  ,
    "E1"           , "P1"         , 10L              , "Project start"        , "Physical Disability" , "Yes"                 ,
    "E2"           , "P2"         , 10L              , "Project start"        , "Physical Disability" , "Client doesn't know"
  ) |>
    dplyr::mutate(date_updated = as.Date("2026-07-10"))

  domestic_violence <- tibble::tribble(
    ~enrollment_id , ~personal_id , ~organization_id , ~data_collection_stage , ~domestic_violence_survivor , ~when_occurred                 , ~currently_fleeing ,
    "E1"           , "P1"         , 10L              , "Project start"        , "Yes"                       , "Client prefers not to answer" , "No"               ,
    "E3"           , "P3"         , 20L              , "Project start"        , "No"                        , NA                             , NA
  ) |>
    dplyr::mutate(date_updated = as.Date("2026-08-01"))

  e1_start <- tibble::tibble(
    enrollment_id = "E1",
    personal_id = "P1",
    organization_id = 10L,
    data_collection_stage = "Project start",
    date_updated = as.Date("2026-07-05")
  )

  education <- e1_start |>
    dplyr::mutate(
      last_grade_completed = "Grade 12",
      school_status = "Graduated from high school"
    )

  employment <- e1_start |>
    dplyr::mutate(
      employed = "No",
      employment_type = NA_character_,
      not_employed_reason = "Data not collected"
    )

  health <- e1_start |>
    dplyr::mutate(
      general_health_status = "Good",
      dental_health_status = "Good",
      mental_health_status = "Good",
      pregnancy_status = "No"
    )

  services <- tibble::tibble(
    enrollment_id = "E1",
    personal_id = "P1",
    organization_id = 10L,
    date_provided = as.Date("2026-07-15"),
    type_provided = "Case management"
  )

  ethnicity <- tibble::tribble(
    ~personal_id , ~organization_id , ~ethnicity           ,
    "P1"         , 10L              , "White"              ,
    "P2"         , 10L              , "Data not collected" ,
    "P2"         , 10L              , "Asian"              ,
    "P3"         , 20L              , "Data not collected" ,
    "P4"         , 10L              , "White"              ,
    "P5"         , 10L              , "Data not collected"
  )

  list(
    project = project,
    client = client,
    enrollment = enrollment,
    exit = exit,
    income = income,
    benefits = benefits,
    disabilities = disabilities,
    domestic_violence = domestic_violence,
    education = education,
    employment = employment,
    health = health,
    services = services,
    ethnicity = ethnicity
  )
}


#' Write YAML text to a temporary file
#'
#' @param text (String) YAML content.
#' @param env (Environment) Environment whose exit deletes the file.
#'
#' @return (String) Path to the temporary file.
#' @noRd
write_fixture_yaml <- function(text, env = parent.frame()) {
  file <- withr::local_tempfile(
    fileext = ".yml",
    .local_envir = env
  )
  writeLines(
    text = text,
    con = file
  )
  file
}


#' Build the parsed config used by tests
#'
#' @description Grantee A maps to projects 1 and 2. The second grantee has a
#'   name with punctuation, a project whose label no longer matches the data
#'   (project 4), and a project ID that does not exist (99).
#'
#' @return (List) Output of [read_config()].
#' @noRd
make_fixture_config <- function() {
  file <- write_fixture_yaml(
    text = c(
      "period:",
      "  start: 2026-07-01",
      "  end: 2026-09-30",
      "grantees:",
      "  - name: Grantee A",
      "    projects:",
      "      - {id: 1, name: Project A}",
      "      - {id: 2, name: Project B}",
      "  - name: Family & Community Services, Inc.",
      "    projects:",
      "      - {id: 4, name: Project D (old name)}",
      "      - {id: 99, name: Ghost}"
    )
  )
  read_config(file = file)
}
