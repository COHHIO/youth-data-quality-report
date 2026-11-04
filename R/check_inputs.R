#' Build the record-level tables the data quality checks need
#'
#' @description The checks in [run_checks()] only count rows, after the
#'   report filters to one grantee. Everything they count is prepared here,
#'   once for the whole period, and tagged with `project_id` wherever the
#'   record can be attributed to a project.
#'
#'   Orphan records (exits and program-specific records whose enrollment does
#'   not exist) have no `project_id`, so they are kept only in the "All
#'   Grantees" report (see [filter_report_data()]).
#'
#' @param dm (List) Data model from `ryha::create_dm()`.
#' @param population (List) Output of [build_population()].
#' @param sources (List) Output of [build_sources()].
#' @param period (List) `start` and `end` dates, from [read_config()].
#'
#' @return (List) Data frames `any_source`, `services`, `enrollment_client`,
#'   `ethnicity`, `labor`, `record_match`, `duplicates`, and
#'   `orphan_records`.
build_check_inputs <- function(dm, population, sources, period) {
  list(
    any_source = build_any_source_input(
      population = population,
      sources = sources
    ),
    services = build_services_input(
      dm = dm,
      population = population
    ),
    enrollment_client = population$entries |>
      dplyr::inner_join(
        y = sources$enrollment_client |>
          dplyr::select(
            dplyr::all_of(id_columns()),
            relationship_to_ho_h,
            ssn_data_quality,
            ssn_length
          ) |>
          dplyr::mutate(
            relationship_to_ho_h = as.character(relationship_to_ho_h),
            ssn_data_quality = as.character(ssn_data_quality)
          ),
        by = id_columns()
      ),
    ethnicity = population$entries |>
      dplyr::select(dplyr::all_of(id_columns()), project_id) |>
      dplyr::inner_join(
        y = sources$ethnicity |>
          dplyr::select(dplyr::all_of(id_columns()), n_ethnicities, n_missing),
        by = id_columns()
      ),
    labor = population$exits |>
      filter_universe(universe = "hoh_and_or_adult") |>
      dplyr::select(dplyr::all_of(id_columns()), project_id) |>
      dplyr::inner_join(
        y = sources$exit |>
          dplyr::mutate(
            work_place_violence_threats = as.character(
              work_place_violence_threats
            ),
            workplace_promise_difference = as.character(
              workplace_promise_difference
            )
          ) |>
          dplyr::select(
            dplyr::all_of(id_columns()),
            work_place_violence_threats,
            workplace_promise_difference
          ),
        by = id_columns()
      ),
    record_match = build_record_match_input(
      population = population,
      sources = sources
    ),
    duplicates = build_duplicates_input(
      population = population,
      sources = sources
    ),
    orphan_records = build_orphan_records_input(
      dm = dm,
      period = period
    )
  )
}


#' Income sources listed in `IncomeBenefits.csv`
#'
#' @return (Character) Income source column names.
income_source_columns <- function() {
  c(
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
}


#' Non-cash benefit sources listed in `IncomeBenefits.csv`
#'
#' @return (Character) Benefit source column names.
benefits_source_columns <- function() {
  c(
    "snap",
    "wic",
    "tanf_child_care",
    "tanf_transportation",
    "other_tanf",
    "other_benefits_source"
  )
}


#' Health insurance sources listed in `IncomeBenefits.csv`
#'
#' @return (Character) Insurance source column names.
insurance_source_columns <- function() {
  c(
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
}


#' Flag whether any individual source was selected
#'
#' @description Income, benefits, and health insurance each have an "any
#'   source" question followed by one Yes/No column per source. The two must
#'   agree: "Yes" needs at least one source, "No" needs none.
#'
#' @param data (Data frame) A program-specific source.
#' @param any_source_column (String) The "from any source" column.
#' @param source_columns (Character) The individual source columns.
#'
#' @return (Data frame) `data` with `any_source` (Character) and
#'   `selected_one_or_more_sources` (`"Yes"` or `"No"`).
flag_any_source <- function(data, any_source_column, source_columns) {
  data |>
    dplyr::mutate(
      any_source = as.character(.data[[any_source_column]]),
      selected_one_or_more_sources = dplyr::if_else(
        dplyr::if_any(
          .cols = dplyr::all_of(source_columns),
          .fns = function(source) as.character(source) %in% "Yes"
        ),
        "Yes",
        "No"
      )
    )
}


#' Build the input for the "any source" consistency checks
#'
#' @description Income and benefits are required for heads of household
#'   and/or adults, health insurance for all clients, at entry and exit. Only
#'   clients with a record are kept: a missing record is reported by the
#'   record match checks instead.
#'
#' @inheritParams build_check_inputs
#'
#' @return (Data frame) `area`, `stage`, the ID columns, `project_id`,
#'   `any_source`, `selected_one_or_more_sources`, and
#'   `has_total_monthly_income` (income only, otherwise `NA`).
#' @noRd
build_any_source_input <- function(population, sources) {
  # fmt: skip
  areas <- tibble::tribble(
    ~area,              ~source,    ~any_source_column,          ~source_columns,              ~universe,
    "Income",           "income",   "income_from_any_source",    income_source_columns(),     "hoh_and_or_adult",
    "Benefits",         "benefits", "benefits_from_any_source",  benefits_source_columns(),   "hoh_and_or_adult",
    "Health Insurance", "benefits", "insurance_from_any_source", insurance_source_columns(),  "all_clients"
  )

  purrr::pmap(
    areas,
    function(area, source, any_source_column, source_columns, universe) {
      flagged <- sources[[source]] |>
        flag_any_source(
          any_source_column = any_source_column,
          source_columns = source_columns
        ) |>
        dplyr::mutate(
          has_total_monthly_income = if (area == "Income") {
            dplyr::if_else(
              dplyr::coalesce(as.numeric(total_monthly_income), 0) != 0,
              "Yes",
              "No"
            )
          } else {
            NA_character_
          }
        ) |>
        dplyr::select(
          dplyr::all_of(id_columns()),
          stage,
          any_source,
          selected_one_or_more_sources,
          has_total_monthly_income
        )

      purrr::map(
        c(entry = "entries", exit = "exits"),
        function(population_name) {
          population[[population_name]] |>
            filter_universe(universe = universe) |>
            dplyr::select(dplyr::all_of(id_columns()), project_id)
        }
      ) |>
        purrr::list_rbind(names_to = "stage") |>
        dplyr::inner_join(
          y = flagged,
          by = c(id_columns(), "stage")
        ) |>
        dplyr::mutate(area = area, .before = 1)
    }
  ) |>
    purrr::list_rbind()
}


#' Build the input for the services check
#'
#' @description Services are recorded per occurrence, not per stage, so any
#'   service record for an enrollment, whatever its date, counts as a
#'   service provided. Every head of household and/or adult is expected to
#'   receive at least one.
#'
#' @inheritParams build_check_inputs
#'
#' @return (Data frame) `stage`, the ID columns, `project_id`, and
#'   `has_service` (`"Yes"` or `"No"`).
#' @noRd
build_services_input <- function(dm, population) {
  with_services <- dm$services |>
    dplyr::filter(!is.na(type_provided)) |>
    dplyr::distinct(dplyr::pick(dplyr::all_of(id_columns()))) |>
    dplyr::mutate(has_service = "Yes")

  purrr::map(
    c(entry = "entries", exit = "exits"),
    function(population_name) {
      population[[population_name]] |>
        filter_universe(universe = "hoh_and_or_adult") |>
        dplyr::select(dplyr::all_of(id_columns()), project_id)
    }
  ) |>
    purrr::list_rbind(names_to = "stage") |>
    dplyr::left_join(
      y = with_services,
      by = id_columns()
    ) |>
    dplyr::mutate(has_service = dplyr::coalesce(has_service, "No"))
}


#' Build the input for the record match checks
#'
#' @description Every enrollment (and exit) in the period should have a
#'   record in each program-specific file at that stage. Domestic violence
#'   is collected at entry only.
#'
#' @inheritParams build_check_inputs
#'
#' @return (Data frame) `source`, `stage`, the ID columns, `project_id`,
#'   and `has_record` (Logical).
#' @noRd
build_record_match_input <- function(population, sources) {
  # fmt: skip
  pairs <- tibble::tribble(
    ~source,             ~stage,
    "income",            "entry",
    "income",            "exit",
    "benefits",          "entry",
    "benefits",          "exit",
    "disabilities",      "entry",
    "disabilities",      "exit",
    "domestic_violence", "entry",
    "education",         "entry",
    "education",         "exit",
    "employment",        "entry",
    "employment",        "exit",
    "health",            "entry",
    "health",            "exit"
  )

  purrr::pmap(
    pairs,
    function(source, stage) {
      stage_value <- stage
      records <- sources[[source]] |>
        dplyr::filter(stage == stage_value) |>
        dplyr::distinct(dplyr::pick(dplyr::all_of(id_columns()))) |>
        dplyr::mutate(has_record = TRUE)

      population[[if (stage_value == "entry") "entries" else "exits"]] |>
        dplyr::select(dplyr::all_of(id_columns()), project_id) |>
        dplyr::left_join(
          y = records,
          by = id_columns()
        ) |>
        dplyr::mutate(
          source = source,
          stage = stage_value,
          has_record = dplyr::coalesce(has_record, FALSE),
          .before = 1
        )
    }
  ) |>
    purrr::list_rbind()
}


#' Build the input for the orphan record checks
#'
#' @description An orphan is a record whose enrollment does not exist in
#'   `Enrollment.csv`: an exit in the period, or a program-specific record
#'   updated in the period (the files carry no information date). These
#'   cannot be attributed to a project.
#'
#' @inheritParams build_check_inputs
#'
#' @return (Data frame) `source` and the ID columns.
#' @noRd
build_orphan_records_input <- function(dm, period) {
  in_period <- function(date) {
    date <- as.Date(date)
    !is.na(date) & date >= period$start & date <= period$end
  }

  enrollments <- dplyr::select(dm$enrollment, dplyr::all_of(id_columns()))

  sources <- list(
    exit = dplyr::filter(dm$exit, in_period(exit_date)),
    income = dplyr::filter(dm$income, in_period(date_updated)),
    benefits = dplyr::filter(dm$benefits, in_period(date_updated)),
    disabilities = dplyr::filter(dm$disabilities, in_period(date_updated)),
    domestic_violence = dplyr::filter(
      dm$domestic_violence,
      in_period(date_updated)
    ),
    education = dplyr::filter(dm$education, in_period(date_updated)),
    employment = dplyr::filter(dm$employment, in_period(date_updated)),
    health = dplyr::filter(dm$health, in_period(date_updated))
  )

  purrr::map(
    sources,
    function(source_data) {
      source_data |>
        dplyr::distinct(dplyr::pick(dplyr::all_of(id_columns()))) |>
        dplyr::anti_join(
          y = enrollments,
          by = id_columns()
        )
    }
  ) |>
    purrr::list_rbind(names_to = "source")
}


#' Build the input for the duplicate record check
#'
#' @description The duplicates dropped by [keep_latest_record()] are found
#'   over the whole history of every file. Joining them to the population
#'   keeps those of enrollments and exits in the period and tags them with
#'   `project_id`, so each grantee only sees its own.
#'
#' @inheritParams build_check_inputs
#'
#' @return (Data frame) One row per dropped record: `source`, `stage`, the
#'   ID columns, and `project_id`.
#' @noRd
build_duplicates_input <- function(population, sources) {
  population_by_stage <- purrr::map(
    c(entry = "entries", exit = "exits"),
    function(population_name) {
      population[[population_name]] |>
        dplyr::select(dplyr::all_of(id_columns()), project_id)
    }
  ) |>
    purrr::list_rbind(names_to = "stage")

  purrr::map(
    sources,
    function(source_data) {
      attr(source_data, "dropped") %||%
        tibble::tibble(
          enrollment_id = character(),
          personal_id = character(),
          organization_id = integer(),
          stage = character()
        )
    }
  ) |>
    purrr::list_rbind(names_to = "source") |>
    dplyr::inner_join(
      y = population_by_stage,
      by = c(id_columns(), "stage")
    )
}
