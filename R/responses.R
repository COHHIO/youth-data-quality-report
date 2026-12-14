#' Build the long table of response statuses
#'
#' @description The core of the report. For every registry row, starts from
#'   the clients the element is required for (the population at that stage,
#'   restricted to the element's universe and, for follow-up questions, to
#'   clients whose gate answer matches) and classifies each one:
#'
#'   - a value listed in the element's `non_response_values`: that value;
#'   - no record in the source, or a missing (`NA`) value: *Data not
#'     collected*, since by the HMIS definition a missing record is data
#'     that was not collected.
#'   - anything else: *Client provided an answer*.
#'
#'   `response_status` merges every valid answer, for the summary rates;
#'   `response_value` keeps the answer itself (and equals `response_status`
#'   for a non-response), for the distributions in the detail sections.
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
#'   (Character), `response_value` (Character), and `is_response` (Logical).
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
        is.na(has_record) ~ "Data not collected",
        value %in% non_response_values ~ value,
        is.na(value) ~ "Data not collected",
        .default = response_label()
      ),
      is_response = response_status == response_label(),
      response_value = dplyr::if_else(
        is_response,
        value,
        response_status
      )
    ) |>
    dplyr::select(
      dplyr::all_of(id_columns()),
      project_id,
      element,
      stage,
      response_status,
      response_value,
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
#' @return (Data frame) `section`, `file`, `element`, `label`, `stage`,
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
    dplyr::select(section, file, element, label, stage) |>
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


#' Compute response rates per grantee
#'
#' @description The rates of [summarise_response_rates()], once for All
#'   Grantees and once for each grantee with programs (see
#'   [reported_grantees()]), for the grantee comparison in the All Grantees
#'   report. Each grantee's rates come from its own projects' responses, so
#'   they match the summary chart of its own report. Every grantee gets a
#'   row for every element and stage, with `n_total` 0 when none of its
#'   clients were required to answer.
#'
#' @param responses (Data frame) Output of [build_responses()], for All
#'   Grantees.
#' @param registry (Data frame) Output of [create_element_registry()].
#' @param config (List) Output of [read_config()].
#'
#' @return (Data frame) The columns of [summarise_response_rates()] plus
#'   `grantee` (String), All Grantees first and then the grantees in config
#'   order.
summarise_response_rates_by_grantee <- function(responses, registry, config) {
  all_grantees <- purrr::keep(
    config$grantees,
    function(grantee) grantee$is_all_grantees
  )

  purrr::map(
    c(all_grantees, reported_grantees(config = config)),
    function(grantee) {
      responses |>
        dplyr::filter(as.character(project_id) %in% grantee$project_ids) |>
        summarise_response_rates(registry = registry) |>
        dplyr::mutate(
          grantee = grantee$name,
          .before = 1
        )
    }
  ) |>
    purrr::list_rbind()
}


#' Describe how many required clients gave no response to an element
#'
#' @description The sentence below an element's chart and table, giving
#'   the number and share of the clients required to answer who did not
#'   provide a response (any non-response category). The chart and table
#'   show the split by category; this gives the total. A stage with nobody
#'   asked is left out, since [describe_element()] already says why.
#'
#' @param responses (Data frame) Output of [build_responses()], usually
#'   filtered to one grantee.
#' @param element (String) Element ID.
#'
#' @return (String) E.g. "At project start, 12 of the 240 clients (5.0%)
#'   did not provide a response; at project exit, 0 of the 180 (0.0%).",
#'   or `""` when no client was asked.
describe_missing_responses <- function(responses, element) {
  element_id <- element
  stage_names <- c(entry = "project start", exit = "project exit")

  counts <- responses |>
    dplyr::filter(element == element_id) |>
    dplyr::summarise(
      n_missing = sum(!is_response),
      n_total = dplyr::n(),
      .by = stage
    ) |>
    dplyr::arrange(match(stage, names(stage_names))) |>
    dplyr::mutate(
      pct = scales::percent(n_missing / n_total, accuracy = 0.1),
      stage_name = stage_names[stage]
    )

  if (nrow(counts) == 0) {
    return("")
  }

  client_noun <- dplyr::if_else(counts$n_total == 1, "client", "clients")
  first <- glue::glue(
    "{counts$n_missing[1]} of the {counts$n_total[1]} {client_noun[1]} ",
    "required to answer ({counts$pct[1]}) did not provide a response"
  )

  if (nrow(counts) == 1) {
    return(
      as.character(
        glue::glue("At {counts$stage_name[1]}, {first}.")
      )
    )
  }

  as.character(
    glue::glue(
      "At {counts$stage_name[1]}, {first}; at {counts$stage_name[2]}, ",
      "{counts$n_missing[2]} of the {counts$n_total[2]} ({counts$pct[2]})."
    )
  )
}


#' Keep the rows of one data element group
#'
#' @description A data element group is the elements of one HMIS file, or
#'   a subset of them when the file holds more than one group (e.g. the
#'   Health Status elements of `HealthAndDV.csv`, which also holds
#'   Domestic Violence). Shared by the group overview functions.
#'
#' @param data (Data frame) Rows with `file` and `element` columns, e.g.
#'   the registry or the output of [summarise_response_rates()].
#' @param file (String) HMIS file, e.g. `"Disabilities.csv"`.
#' @param elements (Character or `NULL`) Element IDs to keep; `NULL` keeps
#'   every element of `file`.
#'
#' @return (Data frame) The rows of `data` in the group.
#' @noRd
filter_element_group <- function(data, file, elements = NULL) {
  selected_file <- file
  data <- dplyr::filter(data, file == selected_file)

  if (is.null(elements)) {
    return(data)
  }

  dplyr::filter(data, element %in% elements)
}


#' Count how many of a file's questions each required client answered
#'
#' @description The record-level view of a program-specific file, shared
#'   by [plot_record_completeness()] and [table_record_completeness()]. The
#'   per-element tables give how many clients answered each question; this
#'   shows whether the gaps fall on the same records, separating a whole
#'   assessment left blank from one question left out. Each enrollment and
#'   stage required to answer the file's ungated elements (see
#'   [create_element_registry()]) falls in one category: all answered, "k
#'   of K answered" for each partial count, or no answer provided. The last
#'   merges a record entered with every answer missing and no record at all
#'   (the *Missing records* check separates those), because the split
#'   confused readers. Every category gets a row even at zero, so an empty
#'   partial row shows the gaps are not scattered.
#'
#'   The ungated elements of `file` must share one universe at a stage, so
#'   every client is asked the same number of questions (true of
#'   `Disabilities.csv`, required for all clients).
#'
#' @param responses (Data frame) Output of [build_responses()], usually
#'   filtered to one grantee.
#' @param registry (Data frame) Output of [create_element_registry()].
#' @param file (String) Program-specific HMIS file, e.g.
#'   `"Disabilities.csv"`.
#' @param elements (Character or `NULL`) Element IDs to keep when the
#'   group is only part of `file` (e.g. the Health Status elements of
#'   `HealthAndDV.csv`); `NULL` keeps every element of `file`.
#'
#' @return (Data frame) `stage`, `category` (Factor, from all answered to
#'   no answer), `n`, `n_total`, and `pct` (0 to 1, `NA` when `n_total` is
#'   0); or `NULL` when no client was required to answer at any stage.
count_record_completeness <- function(
  responses,
  registry,
  file,
  elements = NULL
) {
  selected_file <- file

  elements <- registry |>
    filter_element_group(
      file = file,
      elements = elements
    ) |>
    dplyr::filter(is.na(gate_column)) |>
    dplyr::distinct(element, stage, universe)

  n_universes <- dplyr::summarise(
    elements,
    n = dplyr::n_distinct(universe),
    .by = stage
  )
  if (any(n_universes$n > 1)) {
    cli::cli_abort(
      "The questions of {.file {selected_file}} must share one universe at each stage."
    )
  }

  per_record <- responses |>
    dplyr::semi_join(
      y = elements,
      by = c("element", "stage")
    ) |>
    dplyr::summarise(
      n_answered = sum(is_response),
      .by = c(dplyr::all_of(id_columns()), stage)
    )

  if (nrow(per_record) == 0) {
    return(NULL)
  }

  n_questions <- dplyr::count(elements, stage, name = "n_questions")
  stages <- intersect(c("entry", "exit"), n_questions$stage)
  k <- max(n_questions$n_questions)

  categories <- c(
    glue::glue("All {k} answered"),
    glue::glue("{seq(from = k - 1, to = 1)} of {k} answered"),
    "None answered"
  )

  per_record |>
    dplyr::left_join(
      y = n_questions,
      by = "stage"
    ) |>
    dplyr::mutate(
      category = dplyr::case_when(
        n_answered == n_questions ~ categories[[1]],
        n_answered > 0 ~ glue::glue("{n_answered} of {n_questions} answered"),
        .default = "None answered"
      ),
      category = factor(category, levels = categories),
      stage = factor(stage, levels = stages)
    ) |>
    dplyr::count(stage, category, .drop = FALSE) |>
    dplyr::mutate(
      stage = as.character(stage),
      n_total = sum(n),
      pct = dplyr::if_else(n_total == 0, NA_real_, n / n_total),
      .by = stage
    )
}


#' Describe which question the records missing one answer left out
#'
#' @description The sentence below [table_record_completeness()]. When the
#'   gaps in a file fall on one question per record, which question it was
#'   says whether a form or workflow leaves it out. Questions are listed
#'   most often left out first. A stage with no such record is left out,
#'   and the sentence is empty when neither stage has any.
#'
#' @inheritParams count_record_completeness
#'
#' @return (String) E.g. "Of the 93 project start records with one
#'   question unanswered, 46 left out HIV/AIDS and 42 Substance Use
#'   Disorder; of the 104 project exit records with one question
#'   unanswered, 72 left out HIV/AIDS and 31 Substance Use Disorder."
describe_one_unanswered <- function(
  responses,
  registry,
  file,
  elements = NULL
) {
  stage_names <- c(entry = "project start", exit = "project exit")

  elements <- registry |>
    filter_element_group(
      file = file,
      elements = elements
    ) |>
    dplyr::filter(is.na(gate_column)) |>
    dplyr::distinct(element, stage, label)

  left_out <- responses |>
    dplyr::semi_join(
      y = elements,
      by = c("element", "stage")
    ) |>
    dplyr::filter(
      sum(!is_response) == 1,
      dplyr::n() > 1,
      .by = c(dplyr::all_of(id_columns()), stage)
    ) |>
    dplyr::filter(!is_response) |>
    dplyr::left_join(
      y = elements,
      by = c("element", "stage")
    ) |>
    dplyr::count(stage, label) |>
    dplyr::arrange(
      match(stage, names(stage_names)),
      dplyr::desc(n),
      label
    )

  if (nrow(left_out) == 0) {
    return("")
  }

  parts <- left_out |>
    dplyr::mutate(
      item = dplyr::if_else(
        dplyr::row_number() == 1,
        glue::glue("{n} left out {label}"),
        glue::glue("{n} {label}")
      ),
      .by = stage
    ) |>
    dplyr::summarise(
      n_records = sum(n),
      items = glue::glue_collapse(
        item,
        sep = ", ",
        last = " and "
      ),
      .by = stage
    ) |>
    dplyr::mutate(
      record_noun = dplyr::if_else(n_records == 1, "record", "records"),
      text = glue::glue(
        "the {n_records} {stage_names[stage]} {record_noun} with one ",
        "question unanswered, {items}"
      )
    )

  paste0(
    "Of ",
    glue::glue_collapse(parts$text, sep = "; of "),
    "."
  )
}


#' Count the population for the report introduction
#'
#' @description Entries are the enrollments that started in the period and
#'   exits those that ended in it. An exit whose enrollment is not among the
#'   period's entries started before the period. Enrollments that started
#'   before the period and had not ended by its end are in neither.
#'
#' @param population (List) Output of [build_population()], usually
#'   filtered to one grantee.
#'
#' @return (Data frame) One row with `n_entries`, `n_households`,
#'   `n_adults_entry`, `n_hoh_and_or_adult_entry`, `n_entries_exited`
#'   (entries that also exited in the period), `n_exits_entered_before`
#'   (exits whose enrollment started before the period), `n_exits`, and
#'   `n_hoh_and_or_adult_exit`.
summarise_population <- function(population) {
  entry_keys <- enrollment_keys(data = population$entries)
  exit_keys <- enrollment_keys(data = population$exits)

  tibble::tibble(
    n_entries = nrow(population$entries),
    n_households = dplyr::n_distinct(population$entries$household_id),
    n_adults_entry = sum(population$entries$is_adult == "Yes"),
    n_hoh_and_or_adult_entry = sum(
      population$entries$is_hoh_and_or_adult == "Yes"
    ),
    n_entries_exited = sum(entry_keys %in% exit_keys),
    n_exits_entered_before = sum(!exit_keys %in% entry_keys),
    n_exits = nrow(population$exits),
    n_hoh_and_or_adult_exit = sum(
      population$exits$is_hoh_and_or_adult == "Yes"
    )
  )
}


#' Describe the population for the report introduction
#'
#' @description Three paragraphs that introduce the report's denominators:
#'   the totals of enrollments and exits; who the enrollments were; and
#'   how many of the enrollments also exited, how many exits came from
#'   earlier enrollments (together the period's exits), and how many exits
#'   were heads of household and/or adults. Counts are in bold, and a
#'   sentence says why adults and heads of household are counted. A
#'   paragraph about a group with no members is left out.
#'
#'   The paragraphs come in two parts so the enrollment checks table can sit
#'   between them, next to the paragraph about the enrollments. Each part
#'   ends with a sentence referencing the check table below it
#'   (`tbl-checks-integrity` or `tbl-checks-exits`).
#'
#' @param counts (Data frame) Output of [summarise_population()].
#' @param period (List) `start` and `end` dates.
#' @param part (String) `"entries"` for the totals and the enrollments
#'   paragraph, or `"exits"` for the exits paragraph.
#'
#' @return (String) Markdown paragraphs separated by blank lines.
describe_population <- function(counts, period, part = c("entries", "exits")) {
  plural <- function(n, singular, plural = paste0(singular, "s")) {
    if (n == 1) singular else plural
  }
  n_noun <- function(n, singular, plural = paste0(singular, "s")) {
    paste(n, plural(n, singular, plural))
  }
  date_text <- function(date) format(as.Date(date), "%m/%d/%Y")

  totals <- glue::glue(
    "During the period from {date_text(period$start)} to ",
    "{date_text(period$end)} there ",
    "{plural(counts$n_entries, 'was', 'were')} ",
    "**{n_noun(counts$n_entries, 'enrollment')}** and ",
    "**{n_noun(counts$n_exits, 'exit')}**."
  )

  entries <- glue::glue(
    "The {n_noun(counts$n_entries, 'enrollment')} ",
    "{plural(counts$n_entries, 'was', 'were')} from ",
    "**{counts$n_households} distinct ",
    "{plural(counts$n_households, 'household')}**. Of these enrollments, ",
    "**{counts$n_adults_entry}** ",
    "{plural(counts$n_adults_entry, 'was an adult', 'were adults')} and ",
    "**{counts$n_hoh_and_or_adult_entry}** ",
    "{plural(counts$n_hoh_and_or_adult_entry, 'was a head', 'were heads')} ",
    "of household and/or ",
    "{plural(counts$n_hoh_and_or_adult_entry, 'adult', 'adults')}. ",
    "These groups are counted because some data elements are only ",
    "collected for them."
  )

  exit_sources <- if (counts$n_entries == 0) {
    glue::glue(
      "All **{n_noun(counts$n_exits, 'exit')}** ",
      "{plural(counts$n_exits, 'was', 'were')} from enrollments that ",
      "started before the period."
    )
  } else if (counts$n_exits_entered_before == 0) {
    glue::glue(
      "Of the {n_noun(counts$n_entries, 'enrollment')}, ",
      "**{counts$n_entries_exited}** also exited during the period, and ",
      "no exit was from an enrollment that started before the period."
    )
  } else {
    glue::glue(
      "Of the {n_noun(counts$n_entries, 'enrollment')}, ",
      "**{counts$n_entries_exited}** also exited during the period. ",
      "The other **{counts$n_exits_entered_before}** ",
      "{plural(counts$n_exits_entered_before, 'exit was', 'exits were')} ",
      "from enrollments that started before the period, for a total of ",
      "**{n_noun(counts$n_exits, 'exit')}**."
    )
  }
  exits <- glue::glue(
    "{exit_sources} Heads of household and/or adults accounted for ",
    "**{counts$n_hoh_and_or_adult_exit}** of the exits."
  )

  scope <- paste(
    "Enrollments that started before the period and had not exited by its",
    "end are not part of this report."
  )

  part <- match.arg(part)
  paragraphs <- switch(
    part,
    entries = c(totals, if (counts$n_entries > 0) entries),
    exits = if (counts$n_exits > 0) paste(exits, scope) else scope
  )
  # Each part ends by introducing the check table printed below it
  table_reference <- switch(
    part,
    entries = "@tbl-checks-integrity shows data quality checks on enrollments.",
    exits = "@tbl-checks-exits shows data quality checks on exits."
  )
  last <- length(paragraphs)
  paragraphs[last] <- paste(paragraphs[last], table_reference)

  paste(paragraphs, collapse = "\n\n")
}
