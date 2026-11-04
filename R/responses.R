#' Build the long table of response statuses
#'
#' @description The core of the report. For every registry row, starts from
#'   the clients the element is required for (the population at that stage,
#'   restricted to the element's universe and, for follow-up questions, to
#'   clients whose gate answer matches) and classifies each one:
#'
#'   - no record in the source: *Missing data record*;
#'   - a value listed in the element's `non_response_values`: that value;
#'   - a missing (`NA`) value: *Data not collected*;
#'   - anything else: *Client provided a response*.
#'
#'   Starting from the population, rather than from the records that exist,
#'   gives the summary rates and the detail tables the same denominator.
#'   For a gated element, a client with no record cannot pass the gate, so it
#'   is left out; its absence is already reported by the gate element.
#'
#' @param registry (Data frame) Output of [create_element_registry()].
#' @param sources (List) Output of [build_sources()].
#' @param population (List) Output of [build_population()].
#'
#' @return (Data frame) One row per client, element, and stage with the ID
#'   columns, `project_id`, `element`, `stage`, `response_status`
#'   (Character), and `is_response` (Logical).
build_responses <- function(registry, sources, population) {
  validate_registry_sources(
    registry = registry,
    sources = sources
  )

  registry |>
    dplyr::select(
      element,
      stage,
      source,
      column,
      universe,
      gate_column,
      gate_value,
      non_response_values
    ) |>
    purrr::pmap(
      function(
        element,
        stage,
        source,
        column,
        universe,
        gate_column,
        gate_value,
        non_response_values
      ) {
        classify_element_responses(
          population = population,
          source_data = sources[[source]],
          element_id = element,
          stage_value = stage,
          column = column,
          universe = universe,
          gate_column = gate_column,
          gate_value = gate_value,
          non_response_values = non_response_values
        )
      }
    ) |>
    purrr::list_rbind()
}


#' Classify the responses of one element at one stage
#'
#' @param population (List) Output of [build_population()].
#' @param source_data (Data frame) The element's source from
#'   [build_sources()].
#' @param element_id (String) Element ID.
#' @param stage_value (String) `"entry"` or `"exit"`.
#' @param column (String) Column holding the responses.
#' @param universe (String) The element's universe.
#' @param gate_column (String) Gate column, or `NA`.
#' @param gate_value (String) Gate value, or `NA`.
#' @param non_response_values (Character) Values that count as non-response.
#'
#' @return (Data frame) Rows as described in [build_responses()].
#' @noRd
classify_element_responses <- function(
  population,
  source_data,
  element_id,
  stage_value,
  column,
  universe,
  gate_column,
  gate_value,
  non_response_values
) {
  clients <- population[[if (stage_value == "entry") "entries" else "exits"]] |>
    filter_universe(universe = universe) |>
    dplyr::select(
      dplyr::all_of(id_columns()),
      project_id
    )

  records <- source_data |>
    dplyr::filter(stage == stage_value) |>
    dplyr::mutate(
      value = as.character(.data[[column]]),
      gate = if (is.na(gate_column)) {
        NA_character_
      } else {
        as.character(.data[[gate_column]])
      },
      has_record = TRUE
    ) |>
    dplyr::select(
      dplyr::all_of(id_columns()),
      value,
      gate,
      has_record
    )

  responses <- clients |>
    dplyr::left_join(
      y = records,
      by = id_columns()
    )

  if (!is.na(gate_column)) {
    responses <- dplyr::filter(responses, gate %in% gate_value)
  }

  responses |>
    dplyr::mutate(
      element = element_id,
      stage = stage_value,
      response_status = dplyr::case_when(
        is.na(has_record) ~ missing_record_label(),
        value %in% non_response_values ~ value,
        is.na(value) ~ "Data not collected",
        .default = response_label()
      ),
      is_response = response_status == response_label()
    ) |>
    dplyr::select(
      dplyr::all_of(id_columns()),
      project_id,
      element,
      stage,
      response_status,
      is_response
    )
}


#' Check that every registry row points at an existing source column
#'
#' @inheritParams build_responses
#'
#' @return Invisibly `NULL`; aborts listing every bad row.
#' @noRd
validate_registry_sources <- function(registry, sources) {
  problems <- registry |>
    dplyr::select(element, stage, source, column, gate_column) |>
    purrr::pmap_chr(
      function(element, stage, source, column, gate_column) {
        if (!source %in% names(sources)) {
          return(glue::glue("{element} ({stage}): unknown source `{source}`"))
        }
        needed <- c(column, stats::na.omit(gate_column))
        absent <- setdiff(needed, names(sources[[source]]))
        if (length(absent) > 0) {
          return(
            glue::glue(
              "{element} ({stage}): `{source}` has no column ",
              "{paste0('`', absent, '`', collapse = ', ')}"
            )
          )
        }
        NA_character_
      }
    ) |>
    stats::na.omit()

  if (length(problems) > 0) {
    cli::cli_abort(
      c(
        "The element registry refers to data that does not exist.",
        purrr::set_names(problems, rep("x", length(problems)))
      )
    )
  }

  invisible(NULL)
}


#' Summarise response rates per element and stage
#'
#' @description The binary view used in the report summary: valid responses
#'   against all non-response categories combined. Gated follow-ups are left
#'   out (see [create_element_registry()]). An element with nobody in its
#'   universe gets a rate of 0 out of 0.
#'
#' @param responses (Data frame) Output of [build_responses()], usually
#'   filtered to one grantee.
#' @param registry (Data frame) Output of [create_element_registry()].
#'
#' @return (Data frame) `section`, `element`, `label`, `stage`,
#'   `n_response`, `n_total`, and `pct_response` (Numeric, 0 to 1).
summarise_response_rates <- function(responses, registry) {
  counts <- responses |>
    dplyr::summarise(
      n_response = sum(is_response),
      n_total = dplyr::n(),
      .by = c(element, stage)
    )

  registry |>
    dplyr::filter(in_summary) |>
    dplyr::select(section, element, label, stage) |>
    dplyr::left_join(
      y = counts,
      by = c("element", "stage")
    ) |>
    dplyr::mutate(
      n_response = dplyr::coalesce(n_response, 0L),
      n_total = dplyr::coalesce(n_total, 0L),
      pct_response = dplyr::if_else(
        n_total == 0,
        0,
        n_response / n_total
      )
    )
}


#' Count the population for the report introduction
#'
#' @param population (List) Output of [build_population()], usually
#'   filtered to one grantee.
#'
#' @return (Data frame) One row with `n_entries`, `n_households`,
#'   `n_adults_entry`, `n_hoh_and_or_adult_entry`, `n_exits`, and
#'   `n_hoh_and_or_adult_exit`.
summarise_population <- function(population) {
  tibble::tibble(
    n_entries = nrow(population$entries),
    n_households = dplyr::n_distinct(population$entries$household_id),
    n_adults_entry = sum(population$entries$is_adult == "Yes"),
    n_hoh_and_or_adult_entry = sum(
      population$entries$is_hoh_and_or_adult == "Yes"
    ),
    n_exits = nrow(population$exits),
    n_hoh_and_or_adult_exit = sum(
      population$exits$is_hoh_and_or_adult == "Yes"
    )
  )
}
