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

  validate_grantee_names(grantees = raw$grantees)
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


#' Check that every grantee has a unique name
#'
#' @description Names select the grantee to render, so they must be present
#'   and unique, and "All Grantees" is reserved for the derived entry.
#'
#' @param grantees (List) The raw `grantees` entry of the config.
#'
#' @return (NULL) Invisibly; aborts on a missing, repeated, or reserved
#'   name.
#' @noRd
validate_grantee_names <- function(grantees) {
  names <- purrr::map_chr(
    grantees,
    function(grantee) grantee$name %||% NA_character_
  )
  repeated <- unique(names[duplicated(names) & !is.na(names)])

  problems <- c(
    if (anyNA(names)) "A grantee has no {.field name}.",
    if (length(repeated) > 0) {
      "Grantee name{?s} {.val {repeated}} {?is/are} used more than once."
    },
    if ("All Grantees" %in% names) {
      "{.val All Grantees} is derived from the other grantees and cannot be listed."
    }
  )

  if (length(problems) > 0) {
    cli::cli_abort(
      c(
        "Invalid grantee names in {.file _config.yml}.",
        purrr::set_names(problems, rep("x", length(problems)))
      )
    )
  }

  invisible(NULL)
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


#' Compare the config against the projects in the data
#'
#' @description Run before rendering a new period to decide whether
#'   `_config.yml` needs updating. Reports four kinds of discrepancy:
#'
#'   - `project_not_in_config`: a project with entries or exits in the period
#'     that no grantee lists. Its `probable_grantee` is the grantee with the
#'     most enrollments among configured projects of the same
#'     `organization_id`.
#'   - `config_project_not_found`: a configured project ID that is not in
#'     `dm$project`.
#'   - `config_name_mismatch`: the project ID exists but its name in the data
#'     differs from the label in the config, usually a rename.
#'   - `config_project_inactive`: a configured project with no entries or
#'     exits in the period. Informational.
#'
#'   Raises a warning when any project is missing from the config, so the
#'   `config_coverage` target surfaces it during `targets::tar_make()`.
#'
#' @param dm (List) Data model from `ryha::create_dm()`.
#' @param config (List) Output of [read_config()].
#'
#' @return (Data frame) One row per discrepancy with `issue`, `project_id`,
#'   `project_name` (name in the data), `config_name` (label in the config),
#'   `grantee`, `organization_id`, and `probable_grantee`.
check_config_coverage <- function(dm, config) {
  configured <- configured_projects(config = config)

  projects <- dm$project |>
    dplyr::mutate(project_id = as.character(project_id)) |>
    dplyr::select(project_id, project_name)

  population <- build_population(
    dm = dm,
    period = config$period
  )
  active_ids <- unique(c(
    population$entries$project_id,
    population$exits$project_id
  ))

  enrollment_projects <- dm$enrollment |>
    dplyr::mutate(
      project_id = as.character(project_id),
      organization_id = as.character(organization_id)
    ) |>
    dplyr::select(project_id, organization_id)

  project_organizations <- enrollment_projects |>
    dplyr::count(project_id, organization_id) |>
    dplyr::slice_max(
      order_by = n,
      n = 1,
      with_ties = FALSE,
      by = project_id
    ) |>
    dplyr::select(project_id, organization_id)

  organization_grantees <- enrollment_projects |>
    dplyr::inner_join(
      y = configured,
      by = "project_id"
    ) |>
    dplyr::count(organization_id, grantee) |>
    dplyr::slice_max(
      order_by = n,
      n = 1,
      with_ties = FALSE,
      by = organization_id
    ) |>
    dplyr::select(organization_id, probable_grantee = grantee)

  not_in_config <- projects |>
    dplyr::filter(
      project_id %in% active_ids,
      !project_id %in% configured$project_id
    ) |>
    dplyr::left_join(
      y = project_organizations,
      by = "project_id"
    ) |>
    dplyr::left_join(
      y = organization_grantees,
      by = "organization_id"
    ) |>
    dplyr::mutate(issue = "project_not_in_config")

  configured_in_data <- configured |>
    dplyr::inner_join(
      y = projects,
      by = "project_id"
    )

  not_found <- configured |>
    dplyr::anti_join(
      y = projects,
      by = "project_id"
    ) |>
    dplyr::mutate(issue = "config_project_not_found")

  name_mismatch <- configured_in_data |>
    dplyr::filter(config_name != project_name) |>
    dplyr::mutate(issue = "config_name_mismatch")

  inactive <- configured_in_data |>
    dplyr::filter(!project_id %in% active_ids) |>
    dplyr::mutate(issue = "config_project_inactive")

  coverage <- dplyr::bind_rows(
    not_in_config,
    not_found,
    name_mismatch,
    inactive
  ) |>
    dplyr::select(
      issue,
      project_id,
      project_name,
      config_name,
      grantee,
      organization_id,
      probable_grantee
    )

  report_config_coverage(coverage = coverage)

  coverage
}


#' Print a summary of the config coverage check
#'
#' @param coverage (Data frame) Output of [check_config_coverage()].
#'
#' @return Invisibly `NULL`. Warns when projects are missing from the config.
#' @noRd
report_config_coverage <- function(coverage) {
  counts <- dplyr::count(coverage, issue)

  if (nrow(counts) == 0) {
    cli::cli_inform(c("v" = "{.file _config.yml} matches the data."))
    return(invisible(NULL))
  }

  cli::cli_inform(
    c(
      "Config coverage:",
      purrr::set_names(
        glue::glue("{counts$issue}: {counts$n}"),
        rep("*", nrow(counts))
      )
    )
  )

  unmapped <- dplyr::filter(coverage, issue == "project_not_in_config")

  if (nrow(unmapped) > 0) {
    cli::cli_warn(
      c(
        "{nrow(unmapped)} active project{?s} {?is/are} not assigned to any grantee in {.file _config.yml}.",
        "i" = "See {.code targets::tar_read(config_coverage)}."
      )
    )
  }

  invisible(NULL)
}


#' Select the grantees to render
#'
#' @description Grantees with no projects in the config would get a report
#'   of empty placeholders, so they are skipped with a warning until their
#'   projects are assigned (see [check_config_coverage()]).
#'
#' @param config (List) Output of [read_config()].
#'
#' @return (List) The grantees with at least one project, "All Grantees"
#'   first.
grantees_to_render <- function(config) {
  has_projects <- purrr::map_lgl(
    config$grantees,
    function(grantee) length(grantee$project_ids) > 0
  )
  skipped <- purrr::map_chr(config$grantees[!has_projects], "name")

  if (length(skipped) > 0) {
    cli::cli_warn(
      c(
        "Skipping {length(skipped)} grantee{?s} with no projects in {.file _config.yml}: {.val {skipped}}.",
        "i" = "See {.code targets::tar_read(config_coverage)} for unassigned projects."
      )
    )
  }

  config$grantees[has_projects]
}


#' Select the grantees covered by the All Grantees report
#'
#' @description The configured grantees with at least one project, in
#'   config order, without the derived "All Grantees" entry. Unlike
#'   [grantees_to_render()] it does not warn, so the report can call it.
#'
#' @param config (List) Output of [read_config()].
#'
#' @return (List) Grantees, as described in [read_config()].
reported_grantees <- function(config) {
  purrr::keep(
    config$grantees,
    function(grantee) {
      !grantee$is_all_grantees && length(grantee$project_ids) > 0
    }
  )
}


#' List the projects assigned to a grantee in the config
#'
#' @param config (List) Output of [read_config()].
#'
#' @return (Data frame) One row per configured project with `grantee`,
#'   `project_id` (Character), and `config_name` (the label in the config).
#' @noRd
configured_projects <- function(config) {
  purrr::keep(
    config$grantees,
    function(grantee) !grantee$is_all_grantees
  ) |>
    purrr::map(
      function(grantee) {
        grantee$projects |>
          dplyr::mutate(grantee = grantee$name)
      }
    ) |>
    purrr::list_rbind(
      ptype = tibble::tibble(
        id = character(),
        name = character(),
        grantee = character()
      )
    ) |>
    dplyr::select(
      grantee,
      project_id = id,
      config_name = name
    )
}


#' List every project in the data and the config
#'
#' @description One row per project found in `dm$project`, in
#'   `_config.yml`, or in both, with its ID, whether the config assigns it to
#'   a grantee, and its entries and exits in the config period. Use it to
#'   look up a project's ID before adding it to `_config.yml`;
#'   [print_projects()] shows the same table grouped by grantee.
#'
#' @param dm (List) Data model from `ryha::create_dm()`, for example
#'   `targets::tar_read(dm)`.
#' @param config (List) Output of [read_config()].
#'
#' @return (Data frame) `project_id` (Character), `project_name` (name in the
#'   data, `NA` for a configured ID that is not in the data), `in_config`
#'   (Logical), `grantee`, `config_name` (label in the config), `in_data`
#'   (Logical), and `entries` and `exits` (Integer, enrollments that started
#'   or ended in the period). Configured projects come first, by grantee in
#'   config order, then the rest, active projects first.
list_projects <- function(dm, config) {
  configured <- configured_projects(config = config)

  projects <- dm$project |>
    dplyr::mutate(
      project_id = as.character(project_id),
      in_data = TRUE
    ) |>
    dplyr::select(project_id, project_name, in_data)

  population <- build_population(
    dm = dm,
    period = config$period
  )

  entries <- dplyr::count(
    population$entries,
    project_id,
    name = "entries"
  )
  exits <- dplyr::count(
    population$exits,
    project_id,
    name = "exits"
  )

  grantee_order <- unique(configured$grantee)

  projects |>
    dplyr::full_join(
      y = configured,
      by = "project_id"
    ) |>
    dplyr::left_join(
      y = entries,
      by = "project_id"
    ) |>
    dplyr::left_join(
      y = exits,
      by = "project_id"
    ) |>
    dplyr::mutate(
      in_config = !is.na(grantee),
      in_data = !is.na(in_data),
      entries = dplyr::coalesce(entries, 0L),
      exits = dplyr::coalesce(exits, 0L)
    ) |>
    dplyr::arrange(
      !in_config,
      match(grantee, grantee_order),
      entries + exits == 0,
      nchar(project_id),
      project_id
    ) |>
    dplyr::select(
      project_id,
      project_name,
      in_config,
      grantee,
      config_name,
      in_data,
      entries,
      exits
    )
}


#' Print every project in the data and the config
#'
#' @description Prints [list_projects()] grouped by grantee, then the
#'   projects no grantee lists, one line per project with its ID, name, and
#'   entries and exits in the period. A configured project whose name in the
#'   data differs from its config label shows the label, and a configured ID
#'   that is not in the data says so.
#'
#' @param dm (List) Data model from `ryha::create_dm()`, for example
#'   `targets::tar_read(dm)`.
#' @param config (List) Output of [read_config()].
#' @param which (String) `"all"` (the default), `"in_config"`, or
#'   `"not_in_config"`.
#' @param active_only (Logical) If `TRUE`, leave out projects with no entries
#'   or exits in the period.
#'
#' @return (Data frame) Invisibly, the rows of [list_projects()] that were
#'   printed.
print_projects <- function(
  dm,
  config,
  which = c("all", "in_config", "not_in_config"),
  active_only = FALSE
) {
  which <- rlang::arg_match(which)

  projects <- list_projects(
    dm = dm,
    config = config
  ) |>
    dplyr::filter(
      which == "all" | in_config == (which == "in_config"),
      !active_only | entries + exits > 0
    )

  period <- glue::glue("{config$period$start} to {config$period$end}")
  cli::cli_text("Projects, with entries and exits from {period}:")

  if (nrow(projects) == 0) {
    cli::cli_text("No projects to show.")
    return(invisible(projects))
  }

  groups <- projects |>
    dplyr::mutate(
      group = dplyr::coalesce(grantee, "Not in _config.yml"),
      line = format_project_line(
        project_id = project_id,
        project_name = project_name,
        config_name = config_name,
        in_data = in_data,
        entries = entries,
        exits = exits
      )
    )

  purrr::walk(
    unique(groups$group),
    function(group_name) {
      lines <- groups$line[groups$group == group_name]
      heading <- glue::glue(
        "{group_name} ({length(lines)} project{ifelse(length(lines) == 1, '', 's')})"
      )
      cli::cli_h2("{heading}")
      cli::cli_verbatim(lines)
    }
  )

  invisible(projects)
}


#' Format one line per project for [print_projects()]
#'
#' @param project_id,project_name,config_name,in_data,entries,exits Columns
#'   of [list_projects()].
#'
#' @return (Character) One line per project.
#' @noRd
format_project_line <- function(
  project_id,
  project_name,
  config_name,
  in_data,
  entries,
  exits
) {
  activity <- dplyr::if_else(
    entries + exits == 0,
    "no entries or exits",
    glue::glue(
      "{entries} entr{ifelse(entries == 1, 'y', 'ies')}, ",
      "{exits} exit{ifelse(exits == 1, '', 's')}"
    )
  )

  note <- dplyr::case_when(
    !in_data ~ glue::glue(" [not in the data; config label: {config_name}]"),
    !is.na(config_name) & config_name != project_name ~
      glue::glue(" [config label: {config_name}]"),
    .default = ""
  )

  name <- dplyr::coalesce(project_name, config_name)

  glue::glue(
    "  {format(project_id, width = max(nchar(project_id)))}  {name}  ",
    "({activity}){note}"
  ) |>
    as.character()
}
