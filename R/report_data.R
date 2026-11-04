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
