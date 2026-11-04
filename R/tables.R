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


#' Tabulate the data quality checks as a scorecard
#'
#' @description Groups the checks by area. Areas with a failing check come
#'   first, and failing checks come first within an area, so problems are
#'   at the top.
#'
#' @param checks (Data frame) Output of [run_checks()].
#'
#' @return (gt_tbl) The scorecard.
table_checks <- function(checks) {
  rows <- checks |>
    dplyr::mutate(
      area_fails = any(status == "fail"),
      .by = area
    ) |>
    dplyr::arrange(
      dplyr::desc(area_fails),
      match(area, check_areas()),
      dplyr::desc(status == "fail")
    ) |>
    dplyr::mutate(
      status = dplyr::if_else(status == "fail", "Fail", "Pass")
    ) |>
    dplyr::select(area, check, status, n_affected, n_total)

  rows |>
    gt::gt(groupname_col = "area") |>
    gt::cols_label(
      check = "Check",
      status = "Result",
      n_affected = "Affected",
      n_total = "Checked"
    ) |>
    gt::sub_missing(
      columns = n_total,
      missing_text = "-"
    ) |>
    gt::fmt_integer(columns = c(n_affected, n_total)) |>
    gt::tab_style(
      style = gt::cell_text(
        color = "#A3252A",
        weight = "bold"
      ),
      locations = gt::cells_body(
        columns = status,
        rows = status == "Fail"
      )
    ) |>
    gt::cols_align(
      align = "left",
      columns = check
    ) |>
    gt::cols_width(
      check ~ gt::pct(61),
      gt::everything() ~ gt::pct(13)
    ) |>
    style_gt()
}


#' Tabulate the response statuses of one element
#'
#' @description The count table under each detail chart: one row per
#'   status, in the chart's stacking order, with counts and shares at entry
#'   and, when the element is collected at exit, at exit.
#'
#' @inheritParams plot_element_responses
#'
#' @return (gt_tbl) The table, or a placeholder when nobody is in the
#'   element's universe.
table_element_responses <- function(responses, registry, element) {
  element_id <- element
  counts <- count_element_statuses(
    responses = responses,
    element = element_id
  )

  if (nrow(counts) == 0) {
    return(table_placeholder(message = "No records in this period"))
  }

  stages <- registry$stage[registry$element == element_id]
  status_order <- names(status_colours(statuses = counts$response_status))

  wide <- counts |>
    dplyr::select(stage, response_status, n) |>
    tidyr::complete(
      stage = stages,
      response_status = status_order,
      fill = list(n = 0L)
    ) |>
    dplyr::mutate(
      pct = if (sum(n) == 0) 0 else n / sum(n),
      .by = stage
    ) |>
    tidyr::pivot_wider(
      names_from = stage,
      values_from = c(n, pct)
    ) |>
    dplyr::arrange(match(response_status, status_order))

  totals <- wide |>
    dplyr::summarise(
      dplyr::across(
        .cols = -response_status,
        .fns = sum
      )
    ) |>
    dplyr::mutate(response_status = "Total")

  table <- dplyr::bind_rows(wide, totals) |>
    dplyr::select(
      response_status,
      dplyr::any_of(c("n_entry", "pct_entry", "n_exit", "pct_exit"))
    ) |>
    gt::gt() |>
    gt::cols_label(
      response_status = "Response status",
      dplyr::starts_with("n_") ~ "Count",
      dplyr::starts_with("pct_") ~ "%"
    ) |>
    gt::fmt_integer(columns = dplyr::starts_with("n_")) |>
    gt::fmt_percent(
      columns = dplyr::starts_with("pct_"),
      decimals = 1
    ) |>
    gt::tab_style(
      style = gt::cell_text(weight = "bold"),
      locations = gt::cells_body(rows = response_status == "Total")
    )

  if ("n_entry" %in% names(wide)) {
    table <- gt::tab_spanner(
      table,
      label = "Project start",
      columns = c(n_entry, pct_entry)
    )
  }
  if ("n_exit" %in% names(wide)) {
    table <- gt::tab_spanner(
      table,
      label = "Project exit",
      columns = c(n_exit, pct_exit)
    )
  }

  style_gt(table)
}


#' Cross-tabulate SSN data quality against the SSN recorded
#'
#' @param check_inputs (List) `check_inputs` from [filter_report_data()].
#'
#' @return (gt_tbl) Counts of enrollments by `ssn_data_quality` (rows) and
#'   SSN length (columns).
table_ssn_crosstab <- function(check_inputs) {
  quality_levels <- c(
    "Full SSN reported",
    "Approximate or partial SSN reported",
    standard_non_response_values()
  )
  length_levels <- c("9 Digits", "1 to 8 Digits", "No Digits")

  check_inputs$enrollment_client |>
    dplyr::mutate(
      ssn_data_quality = factor(ssn_data_quality, levels = quality_levels),
      ssn_length = factor(ssn_length, levels = length_levels)
    ) |>
    dplyr::count(ssn_data_quality, ssn_length, .drop = FALSE) |>
    tidyr::pivot_wider(
      names_from = ssn_length,
      values_from = n,
      values_fill = 0L
    ) |>
    dplyr::mutate(ssn_data_quality = as.character(ssn_data_quality)) |>
    gt::gt() |>
    gt::cols_label(ssn_data_quality = "SSN Data Quality") |>
    gt::tab_spanner(
      label = "SSN Length",
      columns = dplyr::all_of(length_levels)
    ) |>
    style_gt()
}


#' Cross-tabulate the two labor exploitation gate questions
#'
#' @inheritParams table_ssn_crosstab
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
    style_gt()
}


#' Tabulate heads of household and/or adults without a service
#'
#' @inheritParams table_ssn_crosstab
#'
#' @return (gt_tbl) One row each for enrollments and exits with the total,
#'   the count without any service, and its share.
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
