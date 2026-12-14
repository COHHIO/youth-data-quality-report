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
#' @param registry (Data frame) Output of [create_element_registry()].
#' @param period (List) `start` and `end` dates, from [read_config()].
#'
#' @return (List) Data frames `any_source`, `services`, `enrollment_client`,
#'   `ethnicity`, `ethnicity_selections`, `labor`, `safe_exit`,
#'   `pregnancy`, `exit_dates`,
#'   `missing_records`, and `orphan_records`.
build_check_inputs <- function(dm, population, sources, registry, period) {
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
    ethnicity_selections = build_ethnicity_selections_input(
      dm = dm,
      population = population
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
    safe_exit = build_safe_exit_input(
      population = population,
      sources = sources
    ),
    pregnancy = build_pregnancy_input(
      dm = dm,
      population = population,
      sources = sources
    ),
    exit_dates = build_exit_dates_input(
      dm = dm,
      population = population
    ),
    missing_records = build_missing_records_input(
      population = population,
      sources = sources,
      registry = registry
    ),
    orphan_records = build_orphan_records_input(
      dm = dm,
      period = period
    )
  )
}


#' List the race and ethnicity categories selected at each entry
#'
#' @description Race and ethnicity is a multi-select, so its response
#'   table only says whether a client selected any category. This long
#'   table, one row per entry and category selected, feeds
#'   [count_ethnicity_categories()], which counts how many entries selected
#'   each category. Records are per client, so every entry of a client gets
#'   the client's categories, as in [prep_ethnicity()]. A category repeated
#'   in the records is kept once, and *Data not collected* is left out.
#'
#'   `ethnicity` is a factor whose levels are every category `{ryha}`
#'   knows, so a category nobody selected still gets a row and a bar.
#'
#' @inheritParams build_check_inputs
#'
#' @return (Data frame) The ID columns, `project_id`, and `ethnicity`
#'   (Factor).
#' @noRd
build_ethnicity_selections_input <- function(dm, population) {
  categories <- if (is.factor(dm$ethnicity$ethnicity)) {
    levels(dm$ethnicity$ethnicity)
  } else {
    sort(unique(as.character(dm$ethnicity$ethnicity)))
  }
  categories <- setdiff(categories, "Data not collected")

  selections <- dm$ethnicity |>
    dplyr::mutate(ethnicity = as.character(ethnicity)) |>
    dplyr::filter(ethnicity %in% categories) |>
    dplyr::distinct(personal_id, organization_id, ethnicity)

  population$entries |>
    dplyr::select(dplyr::all_of(id_columns()), project_id) |>
    dplyr::inner_join(
      y = selections,
      by = c("personal_id", "organization_id"),
      relationship = "many-to-many"
    ) |>
    dplyr::mutate(ethnicity = factor(ethnicity, levels = categories))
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


#' Build the input for the services checks
#'
#' @description Services are recorded per occurrence, not per stage, so a
#'   service counts for an enrollment when it is dated from the
#'   enrollment's entry date to its exit date. An enrollment with no exit
#'   has no end, so any service from its entry date on counts. Every head of
#'   household and/or adult is expected to receive at least one service
#'   during the enrollment.
#'
#'   Services dated before the entry date or after the exit date are
#'   flagged separately: they belong to the enrollment's record but not to
#'   the time the client was enrolled, so they are a data entry problem of
#'   their own (for example, an enrollment that ended in August with a
#'   service in September). Only whether a client has at least one matters,
#'   not how many or of which type, and the two flags are independent: a
#'   client with services both during and outside the enrollment has both.
#'   A service with no type is not a service, and one with no date cannot
#'   be placed, so neither counts.
#'
#' @inheritParams build_check_inputs
#'
#' @return (Data frame) `stage`, the ID columns, `project_id`,
#'   `has_service` (`"Yes"` or `"No"`, for a service during the
#'   enrollment), and `has_service_outside` (`"Yes"` or `"No"`, for a
#'   service dated before entry or after exit).
#' @noRd
build_services_input <- function(dm, population) {
  enrollments <- purrr::map(
    c(entry = "entries", exit = "exits"),
    function(population_name) {
      population[[population_name]] |>
        filter_universe(universe = "hoh_and_or_adult") |>
        dplyr::select(dplyr::all_of(id_columns()), project_id)
    }
  ) |>
    purrr::list_rbind(names_to = "stage") |>
    dplyr::left_join(
      y = enrollment_dates(dm = dm),
      by = id_columns()
    )

  flags <- enrollments |>
    dplyr::distinct(
      dplyr::pick(dplyr::all_of(id_columns())),
      entry_date,
      exit_date
    ) |>
    dplyr::inner_join(
      y = dm$services |>
        dplyr::filter(
          !is.na(type_provided),
          !is.na(date_provided)
        ) |>
        dplyr::mutate(date_provided = as.Date(date_provided)) |>
        dplyr::select(dplyr::all_of(id_columns()), date_provided),
      by = id_columns()
    ) |>
    dplyr::summarise(
      any_during = any(
        date_provided >= entry_date &
          (is.na(exit_date) | date_provided <= exit_date)
      ),
      any_outside = any(
        date_provided < entry_date |
          (!is.na(exit_date) & date_provided > exit_date)
      ),
      .by = dplyr::all_of(id_columns())
    )

  enrollments |>
    dplyr::left_join(
      y = flags,
      by = id_columns()
    ) |>
    dplyr::mutate(
      has_service = dplyr::if_else(
        dplyr::coalesce(any_during, FALSE),
        "Yes",
        "No"
      ),
      has_service_outside = dplyr::if_else(
        dplyr::coalesce(any_outside, FALSE),
        "Yes",
        "No"
      )
    ) |>
    dplyr::select(
      stage,
      dplyr::all_of(id_columns()),
      project_id,
      has_service,
      has_service_outside
    )
}


#' Entry and exit dates of every enrollment
#'
#' @description One row per enrollment, with its exit date when it has
#'   one. Exit records can be updated, so the latest is kept, as for the
#'   population.
#'
#' @inheritParams build_check_inputs
#'
#' @return (Data frame) The ID columns, `entry_date`, and `exit_date` (both
#'   Date; `exit_date` is `NA` for an enrollment with no exit).
#' @noRd
enrollment_dates <- function(dm) {
  dm$enrollment |>
    keep_latest_record(by = id_columns()) |>
    dplyr::mutate(entry_date = as.Date(entry_date)) |>
    dplyr::select(dplyr::all_of(id_columns()), entry_date) |>
    dplyr::left_join(
      y = dm$exit |>
        keep_latest_record(by = id_columns()) |>
        dplyr::mutate(exit_date = as.Date(exit_date)) |>
        dplyr::select(dplyr::all_of(id_columns()), exit_date),
      by = id_columns()
    )
}


#' Build the input for the safe exit check
#'
#' @description Pairs the client's and the worker's answer to *Safe and
#'   Appropriate Exit* with the destination, for the heads of household
#'   and/or adults who exited in the period (the element's universe).
#'
#' @inheritParams build_check_inputs
#'
#' @return (Data frame) The ID columns, `project_id`, `destination`,
#'   `destination_safe_client`, and `destination_safe_worker` (all
#'   Character).
#' @noRd
build_safe_exit_input <- function(population, sources) {
  population$exits |>
    filter_universe(universe = "hoh_and_or_adult") |>
    dplyr::select(dplyr::all_of(id_columns()), project_id) |>
    dplyr::inner_join(
      y = sources$exit |>
        dplyr::mutate(
          dplyr::across(
            c(destination, destination_safe_client, destination_safe_worker),
            as.character
          )
        ) |>
        dplyr::select(
          dplyr::all_of(id_columns()),
          destination,
          destination_safe_client,
          destination_safe_worker
        ),
      by = id_columns()
    )
}


#' Build the input for the pregnancy check
#'
#' @description Pairs *Pregnancy Status* with the client's sex, at each
#'   stage, for the heads of household and/or adults (the element's
#'   universe). A client with no health record keeps a row with no
#'   pregnancy status, so the check counts every client required to answer.
#'
#' @inheritParams build_check_inputs
#'
#' @return (Data frame) `stage`, the ID columns, `project_id`,
#'   `pregnancy_status`, and `sex` (both Character).
#' @noRd
build_pregnancy_input <- function(dm, population, sources) {
  sex <- dm$client |>
    keep_latest_record(by = c("personal_id", "organization_id")) |>
    dplyr::mutate(sex = as.character(sex)) |>
    dplyr::select(personal_id, organization_id, sex)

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
      y = sources$health |>
        dplyr::mutate(pregnancy_status = as.character(pregnancy_status)) |>
        dplyr::select(dplyr::all_of(id_columns()), stage, pregnancy_status),
      by = c(id_columns(), "stage")
    ) |>
    dplyr::left_join(
      y = sex,
      by = c("personal_id", "organization_id")
    )
}


#' Build the input for the exit date check
#'
#' @description Pairs each exit in the period with the entry date of its
#'   enrollment, which the population drops.
#'
#' @inheritParams build_check_inputs
#'
#' @return (Data frame) The ID columns, `project_id`, `entry_date`, and
#'   `exit_date` (both Date).
#' @noRd
build_exit_dates_input <- function(dm, population) {
  population$exits |>
    dplyr::select(dplyr::all_of(id_columns()), project_id) |>
    dplyr::inner_join(
      y = dm$enrollment |>
        dplyr::mutate(entry_date = as.Date(entry_date)) |>
        dplyr::select(dplyr::all_of(id_columns()), entry_date),
      by = id_columns()
    ) |>
    dplyr::inner_join(
      y = dm$exit |>
        dplyr::mutate(exit_date = as.Date(exit_date)) |>
        dplyr::select(dplyr::all_of(id_columns()), exit_date),
      by = id_columns()
    )
}


#' Build the input for the missing record check
#'
#' @description Lists, for each program-specific data file and collection
#'   point, the clients required to answer at least one of its data
#'   elements, and whether the file holds a record for their enrollment at
#'   that collection point. The required clients are those in the universe
#'   of any of the file's elements at that stage in the registry (gated
#'   follow-ups do not widen it), so the denominator matches the widest
#'   response table of the file. A file not collected at a stage (Domestic
#'   Violence at exit) has no rows for it.
#'
#'   A record counts when any table built from the file has one, so a
#'   Disabilities record of any disability type counts. The missing ones are
#'   already in the *Data not collected* counts of the response tables; the
#'   check shows how much of that comes from a whole record being absent.
#'
#' @inheritParams build_check_inputs
#'
#' @return (Data frame) `file`, `stage`, the ID columns, `project_id`, and
#'   `has_record` (Logical).
#' @noRd
build_missing_records_input <- function(population, sources, registry) {
  file_stages <- registry |>
    dplyr::filter(
      file %in% program_specific_files(),
      is.na(gate_column)
    ) |>
    dplyr::distinct(file, stage, source, universe)

  population_by_stage <- c(entry = "entries", exit = "exits")

  required <- file_stages |>
    dplyr::distinct(file, stage, universe) |>
    purrr::pmap(function(file, stage, universe) {
      population[[population_by_stage[[stage]]]] |>
        filter_universe(universe = universe) |>
        dplyr::select(dplyr::all_of(id_columns()), project_id) |>
        dplyr::mutate(file = file, stage = stage, .before = 1)
    }) |>
    purrr::list_rbind() |>
    dplyr::distinct()

  with_record <- file_stages |>
    dplyr::distinct(file, source) |>
    purrr::pmap(function(file, source) {
      sources[[source]] |>
        dplyr::select(dplyr::all_of(id_columns()), stage) |>
        dplyr::mutate(file = file)
    }) |>
    purrr::list_rbind() |>
    dplyr::distinct() |>
    dplyr::mutate(has_record = TRUE)

  required |>
    dplyr::left_join(
      y = with_record,
      by = c("file", "stage", id_columns())
    ) |>
    dplyr::mutate(
      has_record = dplyr::coalesce(has_record, FALSE),
      file = factor(file, levels = program_specific_files())
    ) |>
    dplyr::arrange(file, stage) |>
    dplyr::mutate(file = as.character(file))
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
