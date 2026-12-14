#' Apply the report's table style
#'
#' @param gt_tbl (gt_tbl) A `{gt}` table.
#'
#' @return (gt_tbl) The table in Roboto with bold column labels.
style_gt <- function(gt_tbl) {
  gt_tbl |>
    gt::tab_options(
      table.font.names = "Roboto",
      column_labels.font.weight = "bold",
      row_group.font.weight = "bold"
    )
}


#' A one-row table for empty data
#'
#' @param message (String) Text to show.
#'
#' @return (gt_tbl) A table with `message` as its only cell.
#' @noRd
table_placeholder <- function(message) {
  tibble::tibble(note = message) |>
    gt::gt() |>
    gt::cols_label(note = "") |>
    style_gt()
}


#' Tabulate the response rates of the elements in one HMIS file
#'
#' @description The counts behind [plot_file_response_rates()]: one row
#'   per element in `file`, in the order of `rates`, and one column per
#'   stage reading "n (x.x%)", the number and percent of required clients
#'   who gave a complete answer, in the style of
#'   [table_element_responses()]. When every element at a stage has the
#'   same number of required clients (as in `Disabilities.csv`, required
#'   for all clients), the stage header gives it ("Project start (N =
#'   430)"); otherwise each cell gives its own, "n of N (x.x%)". A stage
#'   at which an element is not collected reads as a dash, and a stage
#'   with no required clients is greyed out.
#'
#' @inheritParams plot_file_response_rates
#'
#' @return (gt_tbl) Columns `label`, then one per stage (`entry`,
#'   `exit`); or a placeholder when `rates` has no rows for `file`.
table_file_response_rates <- function(rates, file, elements = NULL) {
  rates <- filter_element_group(
    data = rates,
    file = file,
    elements = elements
  )

  if (nrow(rates) == 0) {
    return(table_placeholder(message = "No records in this period"))
  }

  stage_names <- c(entry = "Project start", exit = "Project exit")
  stages <- intersect(names(stage_names), rates$stage)

  # A stage whose elements share one N gives it in the header
  stage_totals <- rates |>
    dplyr::summarise(
      n_total = dplyr::if_else(
        dplyr::n_distinct(n_total) == 1,
        dplyr::first(n_total),
        NA_integer_
      ),
      .by = stage
    )
  shared_total <- purrr::set_names(stage_totals$n_total, stage_totals$stage)

  wide <- rates |>
    dplyr::mutate(
      count = dplyr::if_else(
        is.na(shared_total[stage]),
        paste0(n_response, " of ", n_total),
        as.character(n_response)
      ),
      cell = dplyr::if_else(
        n_total == 0,
        paste0(count, " (—)"),
        paste0(
          count,
          " (",
          scales::percent(pct_response, accuracy = 0.1),
          ")"
        )
      ),
      label = factor(label, levels = unique(rates$label))
    ) |>
    dplyr::select(label, stage, cell, n_total) |>
    tidyr::pivot_wider(
      names_from = stage,
      values_from = c(cell, n_total),
      names_glue = "{dplyr::if_else(.value == 'cell', '', 'n_total_')}{stage}"
    ) |>
    dplyr::arrange(label) |>
    dplyr::mutate(label = as.character(label))

  stage_labels <- purrr::map_chr(
    stages,
    function(stage) {
      if (is.na(shared_total[[stage]])) {
        stage_names[[stage]]
      } else {
        paste0(stage_names[[stage]], " (N = ", shared_total[[stage]], ")")
      }
    }
  )

  table <- wide |>
    dplyr::select(
      label,
      dplyr::all_of(stages),
      dplyr::all_of(paste0("n_total_", stages))
    ) |>
    gt::gt() |>
    gt::cols_hide(columns = dplyr::all_of(paste0("n_total_", stages))) |>
    gt::cols_label(
      .list = c(
        list(label = "Data element"),
        purrr::set_names(as.list(stage_labels), stages)
      )
    ) |>
    gt::cols_align(
      align = "right",
      columns = dplyr::all_of(stages)
    ) |>
    gt::sub_missing(missing_text = "—")

  table <- purrr::reduce(
    .x = stages,
    .f = function(table, stage) {
      gt::tab_style(
        data = table,
        style = gt::cell_text(color = report_palette()$muted),
        locations = gt::cells_body(
          columns = dplyr::all_of(stage),
          rows = is.na(.data[[paste0("n_total_", stage)]]) |
            .data[[paste0("n_total_", stage)]] == 0
        )
      )
    },
    .init = table
  )

  style_gt(gt_tbl = table)
}


#' Tabulate how many of a file's questions each required client answered
#'
#' @description The counts behind [plot_record_completeness()]: one row
#'   per category of [count_record_completeness()] and one column per
#'   stage headed "Project start (N = ...)", each cell "n (x.x%)". Zero
#'   cells are grey, and *None answered* above zero is bold, as in
#'   [table_element_responses()].
#'
#' @inheritParams count_record_completeness
#'
#' @return (gt_tbl) Columns `category`, then one per stage (`entry`,
#'   `exit`) with a hidden count column (`n_entry`, `n_exit`); or a
#'   placeholder when no client was required to answer.
table_record_completeness <- function(
  responses,
  registry,
  file,
  elements = NULL
) {
  counts <- count_record_completeness(
    responses = responses,
    registry = registry,
    file = file,
    elements = elements
  )

  if (is.null(counts)) {
    return(table_placeholder(message = "No client was asked these questions in this period"))
  }

  stage_names <- c(entry = "Project start", exit = "Project exit")
  stages <- intersect(names(stage_names), counts$stage)
  stage_totals <- dplyr::distinct(counts, stage, n_total)
  no_answer <- utils::tail(levels(counts$category), 1)

  wide <- counts |>
    dplyr::mutate(
      label = dplyr::if_else(
        n_total == 0,
        "—",
        paste0(
          n,
          " (",
          scales::percent(pct, accuracy = 0.1),
          ")"
        )
      )
    ) |>
    dplyr::select(stage, category, label, n) |>
    tidyr::pivot_wider(
      names_from = stage,
      values_from = c(label, n),
      names_glue = "{dplyr::if_else(.value == 'n', 'n_', '')}{stage}"
    ) |>
    dplyr::arrange(category) |>
    dplyr::mutate(category = as.character(category)) |>
    dplyr::select(
      category,
      dplyr::all_of(stages),
      dplyr::all_of(paste0("n_", stages))
    )

  table <- wide |>
    gt::gt() |>
    gt::cols_hide(columns = dplyr::all_of(paste0("n_", stages))) |>
    gt::cols_label(
      .list = c(
        list(category = "Questions answered"),
        purrr::set_names(
          as.list(
            paste0(
              stage_names[stages],
              " (N = ",
              stage_totals$n_total[match(stages, stage_totals$stage)],
              ")"
            )
          ),
          stages
        )
      )
    ) |>
    gt::cols_align(
      align = "right",
      columns = dplyr::all_of(stages)
    )

  table <- purrr::reduce(
    .x = stages,
    .f = function(table, stage) {
      n <- wide[[paste0("n_", stage)]]
      table |>
        gt::tab_style(
          style = gt::cell_text(color = report_palette()$muted),
          locations = gt::cells_body(
            columns = dplyr::all_of(stage),
            rows = n == 0
          )
        ) |>
        gt::tab_style(
          style = gt::cell_text(weight = "bold"),
          locations = gt::cells_body(
            columns = dplyr::all_of(stage),
            rows = n > 0 & wide$category %in% no_answer
          )
        )
    },
    .init = table
  )

  style_gt(gt_tbl = table)
}


#' Cross-tabulate the two labor exploitation gate questions
#'
#' @param check_inputs (List) `check_inputs` from [filter_report_data()].
#'
#' @return (gt_tbl) Counts of heads of household and/or adult exits by
#'   workplace violence threats (rows) and workplace promise difference
#'   (columns).
table_labor_crosstab <- function(check_inputs) {
  answer_levels <- c("Yes", "No", standard_non_response_values())

  check_inputs$labor |>
    dplyr::mutate(
      work_place_violence_threats = factor(
        work_place_violence_threats,
        levels = answer_levels
      ),
      workplace_promise_difference = factor(
        workplace_promise_difference,
        levels = answer_levels
      )
    ) |>
    dplyr::count(
      work_place_violence_threats,
      workplace_promise_difference,
      .drop = FALSE
    ) |>
    tidyr::pivot_wider(
      names_from = workplace_promise_difference,
      values_from = n,
      values_fill = 0L
    ) |>
    dplyr::mutate(
      work_place_violence_threats = as.character(work_place_violence_threats)
    ) |>
    gt::gt() |>
    gt::cols_label(
      work_place_violence_threats = "Workplace Violence Threats"
    ) |>
    gt::tab_spanner(
      label = "Workplace Promise Difference",
      columns = dplyr::all_of(answer_levels)
    ) |>
    # Wide enough for each answer to sit on one line; Yes and No need little
    gt::cols_width(
      work_place_violence_threats ~ gt::pct(34),
      dplyr::all_of(c("Yes", "No")) ~ gt::pct(7),
      dplyr::everything() ~ gt::pct(52 / 3)
    ) |>
    style_gt()
}


#' Tabulate heads of household and/or adults without a service
#'
#' @description Only services dated during the enrollment count (see
#'   [build_services_input()]).
#'
#' @inheritParams table_labor_crosstab
#'
#' @return (gt_tbl) One row each for enrollments and exits with the total,
#'   the count without a service during the enrollment, and its share.
table_services <- function(check_inputs) {
  check_inputs$services |>
    dplyr::mutate(stage = factor(stage, levels = c("entry", "exit"))) |>
    dplyr::summarise(
      total = dplyr::n(),
      n_without_service = sum(has_service == "No"),
      .by = stage
    ) |>
    tidyr::complete(
      stage,
      fill = list(total = 0L, n_without_service = 0L)
    ) |>
    dplyr::arrange(stage) |>
    dplyr::mutate(
      population = dplyr::if_else(stage == "entry", "Enrollments", "Exits"),
      pct_without_service = dplyr::if_else(
        total == 0,
        0,
        n_without_service / total
      )
    ) |>
    dplyr::select(population, total, n_without_service, pct_without_service) |>
    gt::gt() |>
    gt::cols_label(
      population = "Heads of Household and/or Adults",
      total = "Total",
      n_without_service = "Without a Service",
      pct_without_service = "% Without a Service"
    ) |>
    gt::fmt_percent(
      columns = pct_without_service,
      decimals = 1
    ) |>
    style_gt()
}


#' Cross-tabulate SSN data quality against the SSN recorded
#'
#' @description One row per SSN Data Quality value and one column per number
#'   of digits recorded in the SSN field, counting enrollments. Each value
#'   expects one length (see [ssn_expected_length()]), so every other cell
#'   is a mismatch: above zero it is bold red on a red tint, the same red as
#'   a failed check. Every value and length gets a row or column, even at
#'   zero, and zero cells are grey, so the table reads the same in every
#'   report.
#'
#' @param check_inputs (List) `check_inputs` from [filter_report_data()].
#'
#' @return (gt_tbl) Columns `ssn_data_quality`, `9 Digits`, `1 to 8 Digits`
#'   and `No Digits`; or a placeholder when there are no enrollments.
table_ssn_length <- function(check_inputs) {
  enrollments <- check_inputs$enrollment_client

  if (nrow(enrollments) == 0) {
    return(table_placeholder(message = "No records in this period"))
  }

  expected <- ssn_expected_length()
  length_levels <- c("9 Digits", "1 to 8 Digits", "No Digits")

  wide <- enrollments |>
    dplyr::mutate(
      ssn_data_quality = factor(
        ssn_data_quality,
        levels = names(expected)
      ),
      ssn_length = factor(
        ssn_length,
        levels = length_levels
      )
    ) |>
    dplyr::count(
      ssn_data_quality,
      ssn_length,
      .drop = FALSE
    ) |>
    tidyr::pivot_wider(
      names_from = ssn_length,
      values_from = n,
      values_fill = 0L
    ) |>
    dplyr::mutate(ssn_data_quality = as.character(ssn_data_quality))

  table <- wide |>
    gt::gt() |>
    gt::cols_label(ssn_data_quality = "Data Quality Status") |>
    gt::tab_spanner(
      label = "SSN Length",
      columns = dplyr::all_of(length_levels)
    ) |>
    gt::cols_align(
      align = "right",
      columns = dplyr::all_of(length_levels)
    ) |>
    # Wide enough for each status to sit on one line
    gt::cols_width(
      ssn_data_quality ~ gt::pct(46),
      dplyr::everything() ~ gt::pct(18)
    )

  # Grey where nobody has the pairing, and red where a mismatch did occur
  table <- purrr::reduce(
    .x = length_levels,
    .f = function(table, length) {
      n <- wide[[length]]
      mismatch <- expected[wide$ssn_data_quality] != length
      table |>
        gt::tab_style(
          style = gt::cell_text(color = report_palette()$muted),
          locations = gt::cells_body(
            columns = dplyr::all_of(length),
            rows = which(n == 0)
          )
        ) |>
        gt::tab_style(
          style = list(
            gt::cell_text(
              color = report_palette()$fail,
              weight = "bold"
            ),
            gt::cell_fill(color = tint_colour(colour = report_palette()$fail))
          ),
          locations = gt::cells_body(
            columns = dplyr::all_of(length),
            rows = which(n > 0 & mismatch)
          )
        )
    },
    .init = table
  )

  style_gt(gt_tbl = table)
}


#' Cross-tabulate relationship to head of household against age at entry
#'
#' @description One row per Relationship to Head of Household value and one
#'   column per age group of the Date of Birth section, counting entries, so
#'   readers can spot implausible pairings (a very young head of household,
#'   or a head of household's child older than the head). Both elements are
#'   required of every client at entry, so the table counts the same entries
#'   as their response tables, and a missing record shows as *Data not
#'   collected*. Rows and columns follow the order of those response tables
#'   (from [count_element_values()]), and every value gets a row or column
#'   even at zero, with zero cells in grey.
#'
#'   Heads of household in the 0-5 and 6-13 groups are the clients the
#'   *Heads of household younger than 14* check counts (see
#'   [check_hoh_age()]), so those cells are bold red on a red tint above
#'   zero, as a failed check is. Other pairings are left for the reader to
#'   judge.
#'
#' @inheritParams table_element_responses
#'
#' @return (gt_tbl) Column `relationship_to_ho_h`, then one column per age
#'   group; or a placeholder when there are no entries.
table_relationship_by_age <- function(responses, registry) {
  relationship_levels <- count_element_values(
    responses = responses,
    registry = registry,
    element = "relationship_to_ho_h",
    stage = "entry"
  )$response_value |>
    as.character()
  age_levels <- count_element_values(
    responses = responses,
    registry = registry,
    element = "date_of_birth",
    stage = "entry"
  )$response_value |>
    as.character()

  if (length(relationship_levels) == 0 || length(age_levels) == 0) {
    return(table_placeholder(message = "No entries in this period"))
  }

  wide <- responses |>
    dplyr::filter(
      stage == "entry",
      element %in% c("relationship_to_ho_h", "date_of_birth")
    ) |>
    tidyr::pivot_wider(
      id_cols = dplyr::all_of(id_columns()),
      names_from = element,
      values_from = response_value
    ) |>
    dplyr::mutate(
      relationship_to_ho_h = factor(
        relationship_to_ho_h,
        levels = relationship_levels
      ),
      date_of_birth = factor(
        date_of_birth,
        levels = age_levels
      )
    ) |>
    dplyr::count(
      relationship_to_ho_h,
      date_of_birth,
      .drop = FALSE
    ) |>
    tidyr::pivot_wider(
      names_from = date_of_birth,
      values_from = n,
      values_fill = 0L
    ) |>
    dplyr::mutate(relationship_to_ho_h = as.character(relationship_to_ho_h))

  flagged_ages <- intersect(c("0-5", "6-13"), age_levels)
  is_hoh <- wide$relationship_to_ho_h == "Self (head of household)"
  non_response_ages <- intersect(
    age_levels,
    registry$non_response_values[[which(
      registry$element == "date_of_birth" & registry$stage == "entry"
    )]]
  )

  table <- wide |>
    gt::gt() |>
    gt::cols_label(relationship_to_ho_h = "Relationship to Head of Household") |>
    gt::tab_spanner(
      label = "Age at Project Start",
      columns = dplyr::all_of(age_levels)
    ) |>
    gt::cols_align(
      align = "right",
      columns = dplyr::all_of(age_levels)
    ) |>
    # Wide enough for each relationship to sit on one line, and for the
    # non-response headers to wrap without running into the age group
    # beside them. gt evaluates the formulas without this function's
    # variables, so the widths are built as values
    gt::cols_width(
      relationship_to_ho_h ~ gt::pct(49),
      rlang::new_formula(
        lhs = rlang::expr(dplyr::all_of(!!non_response_ages)),
        rhs = gt::pct(11)
      ),
      rlang::new_formula(
        lhs = quote(dplyr::everything()),
        rhs = gt::pct(
          (51 - 11 * length(non_response_ages)) /
            (length(age_levels) - length(non_response_ages))
        )
      )
    )

  # Grey where nobody has the pairing, and red where a check failed
  table <- purrr::reduce(
    .x = age_levels,
    .f = function(table, age) {
      n <- wide[[age]]
      table |>
        gt::tab_style(
          style = gt::cell_text(color = report_palette()$muted),
          locations = gt::cells_body(
            columns = dplyr::all_of(age),
            rows = which(n == 0)
          )
        ) |>
        gt::tab_style(
          style = list(
            gt::cell_text(
              color = report_palette()$fail,
              weight = "bold"
            ),
            gt::cell_fill(color = tint_colour(colour = report_palette()$fail))
          ),
          locations = gt::cells_body(
            columns = dplyr::all_of(age),
            rows = which(n > 0 & is_hoh & age %in% flagged_ages)
          )
        )
    },
    .init = table
  )

  style_gt(gt_tbl = table)
}


#' Count the entries that selected each race and ethnicity category
#'
#' @description Race and ethnicity is a multi-select, so the response table
#'   only says whether a client selected any category. This counts each
#'   category on its own, as the youth annual reports do: an entry that
#'   selected several categories counts under each, so each share is out of
#'   all entries and the shares can add up to more than 100%. The
#'   denominator is every entry required to answer, the same N as the
#'   response table, so entries with no category selected count in the
#'   denominator only. Every category gets a row, even at zero; the most
#'   common comes first. Shared by [plot_ethnicity_categories()] and
#'   [table_ethnicity_categories()].
#'
#' @param responses (Data frame) `responses` from [filter_report_data()].
#' @param check_inputs (List) `check_inputs` from [filter_report_data()].
#'
#' @return (Data frame) `ethnicity` (Factor, most common first), `n`,
#'   `n_total`, and `pct`; or `NULL` when no entry was required to answer.
count_ethnicity_categories <- function(responses, check_inputs) {
  n_total <- sum(
    responses$element == "race_and_ethnicity" & responses$stage == "entry"
  )

  if (n_total == 0) {
    return(NULL)
  }

  check_inputs$ethnicity_selections |>
    dplyr::count(
      ethnicity,
      .drop = FALSE
    ) |>
    dplyr::mutate(
      ethnicity = as.character(ethnicity),
      n_total = n_total,
      pct = n / n_total
    ) |>
    dplyr::arrange(
      dplyr::desc(n),
      ethnicity
    ) |>
    dplyr::mutate(ethnicity = factor(ethnicity, levels = ethnicity))
}


#' Tabulate the entries that selected each race and ethnicity category
#'
#' @description The exact counts behind [plot_ethnicity_categories()], one
#'   row per category, each cell "n (x.x%)" out of all entries required to
#'   answer (see [count_ethnicity_categories()]). Zero cells are grey, as in
#'   [table_element_responses()].
#'
#' @inheritParams count_ethnicity_categories
#'
#' @return (gt_tbl) Columns `ethnicity` and `entries`, with a hidden count
#'   column `n`; or a placeholder when no entry was required to answer.
table_ethnicity_categories <- function(responses, check_inputs) {
  counts <- count_ethnicity_categories(
    responses = responses,
    check_inputs = check_inputs
  )

  if (is.null(counts)) {
    return(table_placeholder(message = "No client was asked this question in this period"))
  }

  counts |>
    dplyr::mutate(
      ethnicity = as.character(ethnicity),
      entries = paste0(
        n,
        " (",
        scales::percent(pct, accuracy = 0.1),
        ")"
      )
    ) |>
    dplyr::select(ethnicity, entries, n) |>
    gt::gt() |>
    gt::cols_hide(columns = n) |>
    gt::cols_label(
      ethnicity = "Race and ethnicity",
      entries = paste0("Project start (N = ", counts$n_total[[1]], ")")
    ) |>
    gt::cols_align(
      align = "right",
      columns = entries
    ) |>
    gt::tab_style(
      style = gt::cell_text(color = report_palette()$muted),
      locations = gt::cells_body(
        columns = entries,
        rows = n == 0
      )
    ) |>
    style_gt()
}


#' Tabulate the number of race and ethnicity categories selected per entry
#'
#' @description Race and ethnicity is a multi-select, so a client can
#'   select several categories. One row per number of categories selected
#'   (other than *Data not collected*), from zero to the seven HMIS
#'   categories, lets the reader spot implausible records such as a client
#'   with every category selected. Zero counts the entries without a
#'   response, whether their only record is *Data not collected* or they
#'   have no record, so the column is out of every entry required to
#'   answer, the same N as [table_element_responses()]; it is bold when
#'   above zero, like the non-responses there. Every number gets a row,
#'   even at zero, and zero cells are grey. Each entry is counted, so a
#'   client with several entries in the period counts once per entry.
#'
#' @inheritParams count_ethnicity_categories
#'
#' @return (gt_tbl) Columns `n_ethnicities` and `entries` reading
#'   "n (x.x%)", with a hidden count column `n`; or a placeholder when no
#'   entry was required to answer.
table_ethnicity_selections <- function(responses, check_inputs) {
  n_total <- sum(
    responses$element == "race_and_ethnicity" & responses$stage == "entry"
  )

  if (n_total == 0) {
    return(table_placeholder(message = "No client was asked this question in this period"))
  }

  entries <- check_inputs$ethnicity |>
    dplyr::filter(n_ethnicities > 0)

  # The HMIS Data Standards list seven race and ethnicity categories; a
  # higher count means repeated selections and still gets its own row
  n_levels <- seq_len(max(c(7, entries$n_ethnicities)))

  selected <- entries |>
    dplyr::count(n_ethnicities) |>
    tidyr::complete(
      n_ethnicities = n_levels,
      fill = list(n = 0L)
    )

  rows <- selected |>
    dplyr::bind_rows(
      tibble::tibble(
        n_ethnicities = 0L,
        n = n_total - sum(selected$n)
      )
    ) |>
    dplyr::arrange(n_ethnicities) |>
    dplyr::mutate(
      entries = paste0(
        n,
        " (",
        scales::percent(n / n_total, accuracy = 0.1),
        ")"
      )
    ) |>
    dplyr::select(n_ethnicities, entries, n)

  rows |>
    gt::gt() |>
    gt::cols_hide(columns = n) |>
    gt::cols_label(
      n_ethnicities = "Categories selected",
      entries = paste0("Entries (N = ", n_total, ")")
    ) |>
    gt::cols_align(
      align = "right",
      columns = entries
    ) |>
    gt::cols_align(
      align = "center",
      columns = n_ethnicities
    ) |>
    gt::tab_style(
      style = gt::cell_text(color = report_palette()$muted),
      locations = gt::cells_body(
        columns = entries,
        rows = n == 0
      )
    ) |>
    gt::tab_style(
      style = gt::cell_text(weight = "bold"),
      locations = gt::cells_body(
        columns = entries,
        rows = n_ethnicities == 0 & n > 0
      )
    ) |>
    style_gt()
}


#' Tabulate the combinations of race and ethnicity categories selected
#'
#' @description Follows [table_ethnicity_selections()]: among the entries
#'   that selected more than one category, how many selected each
#'   combination, so the reader can judge whether the combinations make
#'   sense (a combination that looks unlikely may still be a client's
#'   genuine identity). Only combinations someone selected are listed, most
#'   common first; within a combination the categories are in alphabetical
#'   order, one per line so each reads on its own. The cells are counts
#'   only: the shares are already in [table_ethnicity_selections()], and
#'   the caption says the table covers entries with more than one category.
#'   Each entry is counted, as in the response table.
#'
#' @inheritParams table_ssn_length
#'
#' @return (gt_tbl) Columns `combination` (Markdown, with a hard line
#'   break after each "+") and `n`; or a placeholder when no entry selected more
#'   than one category.
table_ethnicity_combinations <- function(check_inputs) {
  combinations <- check_inputs$ethnicity_selections |>
    dplyr::summarise(
      n_categories = dplyr::n(),
      combination = paste(
        sort(as.character(ethnicity)),
        # A Markdown hard line break: Quarto renders the cell as Markdown,
        # and an HTML <br> is dropped in Typst
        collapse = " +\\\n"
      ),
      .by = dplyr::all_of(id_columns())
    ) |>
    dplyr::filter(n_categories > 1)

  if (nrow(combinations) == 0) {
    return(
      table_placeholder(message = "No entry selected more than one category")
    )
  }

  combinations |>
    dplyr::count(combination) |>
    dplyr::arrange(
      dplyr::desc(n),
      combination
    ) |>
    gt::gt() |>
    gt::fmt_markdown(columns = combination) |>
    gt::cols_label(
      combination = "Categories selected",
      n = "Entries"
    ) |>
    # The Markdown cells otherwise stretch the table to the page width in
    # two equal columns, which wraps the longer category names
    gt::cols_width(
      combination ~ gt::px(320),
      n ~ gt::px(70)
    ) |>
    gt::cols_align(
      align = "right",
      columns = n
    ) |>
    style_gt()
}


#' Tabulate the responses of one element
#'
#' @description The detail table, with the exact counts behind
#'   [plot_element_responses()]: one row per value the element can take,
#'   the valid answers first (most common first, or in scale order, see
#'   [ordinal_elements()]) and then each non-response category, with one column per stage headed by the number of required
#'   clients. Row groups separate the answers given from the non-responses.
#'   Every value gets a row, even at zero, so the reader knows for sure
#'   there are none, except that an element with more valid values than
#'   [max_values_with_zeros()] (Living Situation) leaves out the values no
#'   client gave at any stage. A value that a stage does not use shows a
#'   dash, and a value no stage in the table uses has no row. Zero
#'   cells are greyed out and non-responses above zero are bold, so the eye
#'   goes to the non-responses that did occur; the chart above already
#'   colours them, so the table is not shaded.
#'
#' @param responses (Data frame) Output of [build_responses()], usually
#'   filtered to one grantee.
#' @param registry (Data frame) Output of [create_element_registry()],
#'   passed through [add_response_values()] so that values no client chose
#'   get a row.
#' @param element (String) Element ID.
#' @param stage (String) Optional `"entry"` or `"exit"`, to tabulate one
#'   stage, as for Living Situation, whose lists differ by stage and are
#'   too long to fit both on one page.
#'
#' @return (gt_tbl) Columns `response_value`, then per stage a label
#'   column (`entry`, `exit`) reading "n (x.x%)" and a hidden count column
#'   (`n_entry`, `n_exit`); or a placeholder when nobody is in the
#'   element's universe ([describe_element()] says why). Quarto keeps a
#'   table's caption even without output, so the placeholder stays.
table_element_responses <- function(
  responses,
  registry,
  element,
  stage = NULL
) {
  long <- count_element_values(
    responses = responses,
    registry = registry,
    element = element,
    stage = stage
  )

  if (is.null(long)) {
    return(table_placeholder(message = "No client was asked this question in this period"))
  }

  stage_names <- c(entry = "Project start", exit = "Project exit")
  stages <- intersect(names(stage_names), long$stage)
  n_totals <- dplyr::distinct(long, stage, n_total)

  # A value no stage in the table uses (an exit-only non-response in a
  # table of the entry stage) would be a row of dashes
  long <- dplyr::filter(
    long,
    any(!is.na(n)),
    .by = response_value
  )

  # A long list keeps only the valid values some client gave
  n_valid <- max(
    dplyr::count(dplyr::filter(long, is_response, !is.na(n)), stage)$n,
    0
  )
  if (n_valid > max_values_with_zeros()) {
    given <- long |>
      dplyr::filter(is_response, n > 0) |>
      dplyr::pull(response_value)
    long <- dplyr::filter(long, !is_response | response_value %in% given)
  }

  wide <- long |>
    dplyr::mutate(
      label = dplyr::if_else(
        is.na(n),
        "—",
        paste0(
          n,
          " (",
          scales::percent(pct, accuracy = 0.1),
          ")"
        )
      )
    ) |>
    dplyr::select(stage, response_value, is_response, label, n) |>
    tidyr::pivot_wider(
      names_from = stage,
      values_from = c(label, n),
      names_glue = "{dplyr::if_else(.value == 'n', 'n_', '')}{stage}"
    ) |>
    dplyr::arrange(response_value) |>
    dplyr::mutate(
      response_value = as.character(response_value),
      group = dplyr::if_else(
        is_response,
        response_label(),
        "No response"
      )
    ) |>
    dplyr::select(
      group,
      response_value,
      is_response,
      dplyr::all_of(stages),
      dplyr::all_of(paste0("n_", stages))
    )

  table <- wide |>
    gt::gt(groupname_col = "group") |>
    gt::cols_hide(
      columns = c(is_response, dplyr::all_of(paste0("n_", stages)))
    ) |>
    gt::cols_label(
      .list = c(
        list(response_value = "Response"),
        purrr::set_names(
          as.list(
            paste0(
              stage_names[stages],
              " (N = ",
              n_totals$n_total[match(stages, n_totals$stage)],
              ")"
            )
          ),
          stages
        )
      )
    ) |>
    gt::cols_align(
      align = "right",
      columns = dplyr::all_of(stages)
    )

  # One style per stage and value: grey where nobody gave the value, and
  # bold where a non-response did occur
  cells <- tidyr::expand_grid(
    stage = stages,
    row = seq_len(nrow(wide))
  ) |>
    dplyr::mutate(
      value = wide$response_value[row],
      is_response = wide$is_response[row],
      n = purrr::map2_dbl(
        stage,
        row,
        function(stage, row) wide[[paste0("n_", stage)]][row]
      )
    )

  table <- purrr::reduce(
    .x = purrr::transpose(cells),
    .f = function(table, cell) {
      style <- if (is.na(cell$n) || cell$n == 0) {
        gt::cell_text(color = report_palette()$muted)
      } else if (!cell$is_response) {
        gt::cell_text(weight = "bold")
      }
      if (is.null(style)) {
        return(table)
      }
      gt::tab_style(
        data = table,
        style = style,
        locations = gt::cells_body(
          columns = dplyr::all_of(cell$stage),
          rows = cell$row
        )
      )
    },
    .init = table
  )

  style_gt(gt_tbl = table)
}


#' Count the clients giving each value of one element
#'
#' @description Shared by [table_element_responses()] and
#'   [plot_element_responses()], so the chart and the table cannot
#'   disagree. Every value the element can take at a stage gets a row,
#'   with zero when no client gave it; a value from another stage's list
#'   gets an `NA` count. The share is of the stage's required clients.
#'
#' @inheritParams table_element_responses
#' @param stage (String) Optional `"entry"` or `"exit"`, to keep one stage,
#'   whose own counts then set the value order.
#'
#' @return (Data frame) `stage`, `response_value` (Factor, in display
#'   order: valid values most common first, or in scale order for
#'   [ordinal_elements()], then non-responses), `is_response`, `n`
#'   (Integer, `NA` when the stage does not use the value), `n_total`, and
#'   `pct`; or `NULL` when no client was asked at any stage.
#' @noRd
count_element_values <- function(
  responses,
  registry,
  element,
  stage = NULL
) {
  element_id <- element
  given <- dplyr::filter(responses, element == element_id)

  if (nrow(given) == 0 || !is.null(stage) && !any(given$stage %in% stage)) {
    return(NULL)
  }

  stages <- intersect(
    c("entry", "exit"),
    registry$stage[registry$element == element_id]
  )
  stage_values <- purrr::map(
    purrr::set_names(stages),
    function(stage_value) {
      element_values(
        registry = registry,
        element = element_id,
        stage = stage_value,
        responses = given
      )
    }
  )
  # Values given that the registry does not list still get a row, so no
  # client goes uncounted
  stage_values <- purrr::imap(
    stage_values,
    function(values, stage_value) {
      extra <- setdiff(
        given$response_value[given$stage == stage_value],
        values
      )
      c(values, sort(extra))
    }
  )

  non_responses <- unique(
    unlist(
      registry$non_response_values[registry$element == element_id]
    )
  )
  all_values <- unique(unlist(stage_values))
  counts <- dplyr::count(given, stage, response_value)

  # Most common answer first across both stages (or across the one stage
  # asked for), ties and zeros in level order; a scale keeps its own order
  valid <- setdiff(all_values, non_responses)
  if (!element_id %in% ordinal_elements()) {
    order_counts <- counts[counts$stage %in% (stage %||% stages), ]
    pooled <- purrr::map_int(
      valid,
      function(value) {
        sum(order_counts$n[order_counts$response_value == value])
      }
    )
    valid <- valid[order(-pooled, seq_along(valid))]
  }
  ordered <- c(
    valid,
    intersect(
      names(status_colours(statuses = c(response_label(), all_values))),
      non_responses
    )
  )

  purrr::imap(
    stage_values,
    function(values, stage_value) {
      tibble::tibble(
        stage = stage_value,
        response_value = ordered
      ) |>
        dplyr::left_join(
          y = counts,
          by = c("stage", "response_value")
        ) |>
        dplyr::mutate(
          n = dplyr::case_when(
            !response_value %in% values ~ NA_integer_,
            is.na(n) ~ 0L,
            .default = n
          )
        )
    }
  ) |>
    purrr::list_rbind() |>
    dplyr::mutate(
      n_total = sum(n, na.rm = TRUE),
      pct = dplyr::if_else(n_total == 0, 0, n / n_total),
      .by = stage
    ) |>
    dplyr::mutate(
      is_response = !response_value %in% non_responses,
      response_value = factor(response_value, levels = ordered)
    ) |>
    dplyr::select(stage, response_value, is_response, n, n_total, pct) |>
    dplyr::filter(is.null(.env$stage) | stage %in% .env$stage)
}


#' Tabulate data quality check results
#'
#' @description One row per check. A check run at both stages takes one
#'   row with a *Project start* and a *Project exit* column, and a check
#'   without a stage takes a *Result* column. Only the stages the table's
#'   checks use get a column, so a table of exit-only checks has no
#'   *Project start* column; a dash marks a stage a check does not cover
#'   when another check in the table does. Each cell reads "✓ 0 of 24" in green for a pass or
#'   "✗ 2 of 24" in bold red for a fail, so the result does not rely on
#'   colour alone. Passed checks are listed too, so readers can see what
#'   was tested. Rows keep the order of `checks`, except that with
#'   `element` they follow its order.
#'
#' @param checks (Data frame) Output of [run_checks()].
#' @param area (Character) Areas to show.
#' @param element (Character) Optional elements or sources to restrict to.
#'   `NA` matches checks that do not belong to an element.
#'
#' @return (gt_tbl) Columns `check`, then `entry` and `exit` and/or
#'   `result`, each with a hidden `status_*` column; or a placeholder when
#'   no check matches.
table_checks <- function(checks, area, element = NULL) {
  area_value <- area
  rows <- dplyr::filter(checks, area %in% area_value)

  if (!is.null(element)) {
    element_value <- element
    rows <- rows |>
      dplyr::filter(element %in% element_value) |>
      dplyr::arrange(match(element, element_value))
  }

  if (nrow(rows) == 0) {
    return(table_placeholder(message = "No checks apply in this period"))
  }

  stage_names <- c(
    entry = "Project start",
    exit = "Project exit",
    result = "Result"
  )
  wide <- rows |>
    dplyr::mutate(
      stage = dplyr::coalesce(stage, "result"),
      cell = paste(
        dplyr::if_else(status == "pass", "✓", "✗"),
        dplyr::if_else(
          is.na(n_total),
          as.character(n_affected),
          paste(n_affected, "of", n_total)
        )
      )
    ) |>
    dplyr::select(check, stage, cell, status) |>
    tidyr::pivot_wider(
      names_from = stage,
      values_from = c(cell, status),
      names_glue = "{dplyr::if_else(.value == 'status', 'status_', '')}{stage}"
    )
  # Only the stages the table's checks use get a column (Safe and
  # Appropriate Exit is only checked at exit); a check missing a stage that
  # another check in the table has shows a dash
  stages <- c(
    intersect(c("entry", "exit"), rows$stage),
    if (any(is.na(rows$stage))) "result"
  )
  missing_columns <- setdiff(
    c(stages, paste0("status_", stages)),
    names(wide)
  )
  wide[missing_columns] <- NA_character_
  wide <- wide |>
    dplyr::mutate(
      dplyr::across(
        .cols = dplyr::all_of(stages),
        .fns = function(x) dplyr::coalesce(x, "—")
      )
    ) |>
    dplyr::select(
      check,
      dplyr::all_of(stages),
      dplyr::all_of(paste0("status_", stages))
    )

  table <- wide |>
    gt::gt() |>
    gt::cols_hide(columns = dplyr::all_of(paste0("status_", stages))) |>
    gt::cols_label(
      .list = c(
        list(check = "Check"),
        as.list(stage_names[stages])
      )
    ) |>
    gt::cols_align(
      align = "right",
      columns = dplyr::all_of(stages)
    )

  table <- purrr::reduce(
    .x = stages,
    .f = function(table, stage) {
      status <- wide[[paste0("status_", stage)]]
      table |>
        gt::tab_style(
          style = gt::cell_text(color = report_palette()$pass),
          locations = gt::cells_body(
            columns = dplyr::all_of(stage),
            rows = which(status %in% "pass")
          )
        ) |>
        gt::tab_style(
          style = gt::cell_text(
            color = report_palette()$fail,
            weight = "bold"
          ),
          locations = gt::cells_body(
            columns = dplyr::all_of(stage),
            rows = which(status %in% "fail")
          )
        )
    },
    .init = table
  )

  style_gt(gt_tbl = table)
}


#' Lighten a colour into a background tint
#'
#' @param colour (String) A hex colour.
#'
#' @return (String) The hex colour mixed with three parts white.
#' @noRd
tint_colour <- function(colour) {
  grDevices::colorRampPalette(colors = c(colour, "#FFFFFF"))(4)[3]
}
