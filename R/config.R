#' Read the report configuration
#'
#' @description Reads `_config.yml`, which holds the reporting period and the
#'   grantee to project mapping, validates it, and prepends the derived "All
#'   Grantees" entry. "All Grantees" is the union of every configured project,
#'   so every grantee report plus "All Grantees" covers the same population
#'   (projects missing from the config are surfaced by
#'   [check_config_coverage()] instead).
#'
#'   Projects are keyed by `project_id`, compared as character everywhere, and
#'   carry their `project_name` as a readable label only.
#'
#' @param file (String) Path to the YAML config file.
#'
#' @return (List) `period` (a list of `start` and `end` dates) and `grantees`
#'   (a list of grantees, "All Grantees" first). Each grantee is a list of
#'   `name` (String), `projects` (Data frame of `id` and `name`),
#'   `project_ids` (Character), and `is_all_grantees` (Logical).
read_config <- function(file) {
  raw <- yaml::read_yaml(file = file)

  period <- parse_config_period(period = raw$period)

  validate_project_ids(grantees = raw$grantees)

  grantees <- purrr::map(
    raw$grantees,
    parse_config_grantee
  )

  validate_unique_projects(grantees = grantees)

  all_projects <- purrr::map(grantees, "projects") |>
    purrr::list_rbind()

  all_grantees <- list(
    name = "All Grantees",
    projects = all_projects,
    project_ids = all_projects$id,
    is_all_grantees = TRUE
  )

  list(
    period = period,
    grantees = c(list(all_grantees), grantees)
  )
}


#' Parse and validate the reporting period
#'
#' @param period (List) The `period` entry of the raw config.
#'
#' @return (List) `start` and `end` as dates.
#' @noRd
parse_config_period <- function(period) {
  dates <- list(
    start = as.Date(period$start %||% NA_character_, optional = TRUE),
    end = as.Date(period$end %||% NA_character_, optional = TRUE)
  )

  if (anyNA(unlist(dates))) {
    cli::cli_abort(
      "{.field period} needs a valid {.field start} and {.field end} date."
    )
  }

  if (dates$start > dates$end) {
    cli::cli_abort(
      c(
        "{.field period} {.field start} must be on or before {.field end}.",
        "x" = "Start is {.val {format(dates$start)}}, end is {.val {format(dates$end)}}."
      )
    )
  }

  dates
}


#' Parse one grantee entry of the config
#'
#' @param grantee (List) One element of the raw `grantees` list.
#'
#' @return (List) A grantee as described in [read_config()].
#' @noRd
parse_config_grantee <- function(grantee) {
  projects <- purrr::map(
    grantee$projects,
    function(project) {
      tibble::tibble(
        id = as.character(project$id),
        name = project$name %||% NA_character_
      )
    }
  ) |>
    purrr::list_rbind(
      ptype = tibble::tibble(
        id = character(),
        name = character()
      )
    )

  list(
    name = grantee$name,
    projects = projects,
    project_ids = projects$id,
    is_all_grantees = FALSE
  )
}


#' Check that every configured project has an ID
#'
#' @param grantees (List) The raw `grantees` entry of the config.
#'
#' @return Invisibly `NULL`; aborts when a project has no `id`.
#' @noRd
validate_project_ids <- function(grantees) {
  missing_ids <- purrr::map(
    grantees,
    function(grantee) {
      projects <- purrr::keep(
        grantee$projects,
        function(project) is.null(project$id)
      )

      glue::glue("{grantee$name}: {purrr::map_chr(projects, 'name')}")
    }
  ) |>
    unlist()

  if (length(missing_ids) > 0) {
    cli::cli_abort(
      c(
        "Every project in {.file _config.yml} needs an {.field id}.",
        purrr::set_names(missing_ids, rep("x", length(missing_ids)))
      )
    )
  }

  invisible(NULL)
}


#' Check that no project is assigned to two grantees
#'
#' @param grantees (List) Parsed grantees.
#'
#' @return Invisibly `NULL`; aborts on a duplicate.
#' @noRd
validate_unique_projects <- function(grantees) {
  assignments <- purrr::map(
    grantees,
    function(entry) {
      tibble::tibble(
        grantee = entry$name,
        id = entry$project_ids
      )
    }
  ) |>
    purrr::list_rbind()

  duplicated_ids <- assignments |>
    dplyr::filter(dplyr::n() > 1, .by = id)

  if (nrow(duplicated_ids) > 0) {
    cli::cli_abort(
      c(
        "Each project can belong to only one grantee.",
        "x" = "Project ID{?s} {.val {unique(duplicated_ids$id)}} {?is/are} assigned more than once."
      )
    )
  }

  invisible(NULL)
}


#' Get one grantee from the config
#'
#' @param config (List) Output of [read_config()].
#' @param name (String) Grantee name, exactly as in `_config.yml`, or "All
#'   Grantees".
#'
#' @return (List) The grantee, as described in [read_config()].
get_grantee <- function(config, name) {
  names <- purrr::map_chr(config$grantees, "name")
  match <- which(names == name)

  if (length(match) == 0) {
    cli::cli_abort(
      c(
        "Unknown grantee {.val {name}}.",
        "i" = "Valid grantees: {.val {names}}."
      )
    )
  }

  config$grantees[[match]]
}


#' Convert a name-based config to project IDs
#'
#' @description One-off helper for moving `_config.yml` from the old
#'   structure (`organizations` with `programs` listed by project name) to the
#'   new one (`period` plus `grantees` with projects keyed by `project_id`).
#'   Matching on names silently dropped renamed projects; IDs do not change.
#'
#'   The old "All Grantees" entry is dropped because [read_config()] derives
#'   it. Names that match no project in `dm$project` are left out of the new
#'   file and returned, so they can be resolved by hand. The period is set to
#'   2026-07-01 to 2026-09-30; edit it before use.
#'
#' @param file (String) Path to the config file; it is overwritten.
#' @param dm (List) Data model from `ryha::create_dm()`.
#'
#' @return (Data frame) Invisibly, the `grantee` and `name` of every program
#'   that could not be resolved.
migrate_config_to_ids <- function(file, dm) {
  raw <- yaml::read_yaml(file = file)

  programs <- purrr::map(
    raw$organizations,
    function(organization) {
      tibble::tibble(
        grantee = organization$name,
        name = as.character(unlist(organization$programs))
      )
    }
  ) |>
    purrr::list_rbind() |>
    dplyr::filter(grantee != "All Grantees")

  matched <- programs |>
    dplyr::left_join(
      y = dm$project |>
        dplyr::select(
          id = project_id,
          name = project_name
        ),
      by = "name",
      relationship = "many-to-many"
    )

  unresolved <- matched |>
    dplyr::filter(is.na(id)) |>
    dplyr::select(grantee, name)

  grantee_names <- unique(programs$grantee)

  grantees <- purrr::map(
    grantee_names,
    function(grantee_name) {
      projects <- matched |>
        dplyr::filter(
          grantee == grantee_name,
          !is.na(id)
        )

      list(
        name = grantee_name,
        projects = purrr::map2(
          projects$id,
          projects$name,
          function(id, name) list(id = id, name = name)
        )
      )
    }
  )

  yaml::write_yaml(
    x = list(
      period = list(
        start = "2026-07-01",
        end = "2026-09-30"
      ),
      grantees = grantees
    ),
    file = file
  )

  if (nrow(unresolved) > 0) {
    cli::cli_warn(
      c(
        "{nrow(unresolved)} program name{?s} did not match any project and {?was/were} left out:",
        purrr::set_names(
          glue::glue("{unresolved$grantee}: {unresolved$name}"),
          rep("x", nrow(unresolved))
        )
      )
    )
  }

  invisible(unresolved)
}
