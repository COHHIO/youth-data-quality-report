#' Bundle everything the report reads into one object
#'
#' @description The report reads this single `report_data` target and
#'   filters it once with [filter_report_data()], so rendering never touches
#'   the database or recomputes the pipeline.
#'
#' @param config (List) Output of [read_config()].
#' @param population (List) Output of [build_population()].
#' @param registry (Data frame) Output of [create_element_registry()].
#' @param responses (Data frame) Output of [build_responses()].
#' @param check_inputs (List) Output of [build_check_inputs()].
#'
#' @return (List) `period`, `population`, `registry`, `responses`, and
#'   `check_inputs`.
bundle_report_data <- function(
  config,
  population,
  registry,
  responses,
  check_inputs
) {
  list(
    period = config$period,
    population = population,
    registry = registry,
    responses = responses,
    check_inputs = check_inputs
  )
}


#' Filter the report data to one grantee
#'
#' @description Keeps the rows of every project-tagged table that belong to
#'   the grantee's projects. Orphan records have no project, so they are kept
#'   only for "All Grantees" and set to `NULL` otherwise, which makes
#'   [check_orphan_records()] return no rows.
#'
#' @param report_data (List) Output of [bundle_report_data()].
#' @param project_ids (Character or Numeric) The grantee's project IDs, from
#'   [get_grantee()]. Compared as character.
#' @param is_all_grantees (Logical) Whether the report is for "All
#'   Grantees".
#'
#' @return (List) `report_data` restricted to the grantee.
filter_report_data <- function(report_data, project_ids, is_all_grantees) {
  project_ids <- as.character(project_ids)

  keep_projects <- function(data) {
    if (!is.data.frame(data) || !"project_id" %in% names(data)) {
      return(data)
    }
    dplyr::filter(data, as.character(project_id) %in% project_ids)
  }

  report_data$population <- purrr::map(report_data$population, keep_projects)
  report_data$responses <- keep_projects(report_data$responses)
  report_data$check_inputs <- purrr::map(
    report_data$check_inputs,
    keep_projects
  )

  if (!is_all_grantees) {
    report_data$check_inputs["orphan_records"] <- list(NULL)
  }

  report_data
}


#' Read the report data from the `{targets}` store
#'
#' @description Rendering never runs the pipeline. When the store has no
#'   `report_data` yet, or it was built for another period than the one in
#'   `_config.yml`, this fails with a message saying what to run.
#'
#' @param period (List) `start` and `end` dates, from [read_config()].
#' @param store (String) Path to the `{targets}` data store.
#'
#' @return (List) Output of [bundle_report_data()].
read_report_data <- function(
  period,
  store = targets::tar_config_get("store")
) {
  if (!file.exists(file.path(store, "objects", "report_data"))) {
    cli::cli_abort(
      c(
        "The {.field report_data} target has not been built.",
        "i" = "Run {.code targets::tar_make()} before rendering the report."
      )
    )
  }

  report_data <- targets::tar_read(
    name = report_data,
    store = store
  )

  check_report_period(
    report_data = report_data,
    period = period
  )

  report_data
}


#' Check that the report data matches the configured period
#'
#' @description Guards against rendering a new period's title over the
#'   previous period's numbers, when `_config.yml` was edited but the
#'   pipeline was not run again.
#'
#' @param report_data (List) Output of [bundle_report_data()].
#' @param period (List) `start` and `end` dates, from [read_config()].
#'
#' @return (NULL) Invisibly; aborts when the periods differ.
check_report_period <- function(report_data, period) {
  if (!identical(report_data$period, period)) {
    cli::cli_abort(
      c(
        "The {.field report_data} target was built for another period.",
        "x" = "Built for {format(report_data$period$start)} to {format(report_data$period$end)}; {.file _config.yml} has {format(period$start)} to {format(period$end)}.",
        "i" = "Run {.code targets::tar_make()} before rendering the report."
      )
    )
  }

  invisible(NULL)
}


#' Describe which grantee and programs the report covers
#'
#' @param grantee (List) One grantee from [get_grantee()].
#'
#' @return (String) Markdown for the report introduction.
describe_report_scope <- function(grantee) {
  if (grantee$is_all_grantees) {
    return(
      "This Data Quality Report examines data collected by all grantees across all of their programs."
    )
  }

  if (nrow(grantee$projects) == 0) {
    return(
      paste0(
        "This Data Quality Report examines data collected by the **",
        grantee$name,
        "** grantee, which has no programs assigned in `_config.yml`."
      )
    )
  }

  paste0(
    "This Data Quality Report examines data collected by the **",
    grantee$name,
    "** grantee across the following program(s):\n\n",
    paste0("- ", grantee$projects$name, collapse = "\n")
  )
}


#' Show the detail chart and table of one element
#'
#' @description Used once per element in the report's detail sections:
#'   prints the stacked bar chart and returns the count table, which the
#'   chunk then renders below the chart.
#'
#' @param report_data (List) Output of [filter_report_data()].
#' @param element (String) Element ID.
#'
#' @return (gt_tbl) The element's count table.
show_element <- function(report_data, element) {
  print(
    plot_element_responses(
      responses = report_data$responses,
      registry = report_data$registry,
      element = element
    )
  )

  table_element_responses(
    responses = report_data$responses,
    registry = report_data$registry,
    element = element
  )
}
