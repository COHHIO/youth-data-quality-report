#' COHHIO brand colours
#'
#' @return (List) Named brand colours from the COHHIO style guide.
report_palette <- function() {
  list(
    navy_blue = "#07274A",
    light_blue = "#8EB4E3",
    lighter_blue = "#D8E5F5",
    yellow = "#EFCB68",
    green = "#7DBB77",
    red = "#AE2012",
    ink = "#333333",
    muted = "#767676",
    grid = "#E5E5E5",
    pass = "#2E7D32",
    fail = "#B3261E"
  )
}


#' Colours and order of response statuses
#'
#' @description A fixed colour per status, so a status keeps its colour in
#'   every chart. *Client provided an answer* takes the report's main
#'   blue; the non-response categories run amber to red in order of
#'   severity, with any element-specific non-response (e.g. *Worker does not
#'   know*) in magenta between *Client prefers not to answer* and *Data not
#'   collected*. The five coloured slots were checked for colour-vision
#'   separation; every chart pairs them with a legend and a
#'   count table.
#'
#' @param statuses (Character) Statuses present in the data.
#'
#' @return (Character) Hex colours named by status, in stacking order.
status_colours <- function(statuses) {
  fixed <- c(
    "Client provided an answer" = "#2F70C8",
    "Client doesn't know" = "#E0A82A",
    "Client prefers not to answer" = "#D9602A",
    "Data not collected" = "#A3252A"
  )
  statuses <- unique(statuses)
  others <- sort(setdiff(statuses, names(fixed)))

  ordered <- c(
    names(fixed)[1:3],
    others,
    names(fixed)[4]
  )
  ordered <- ordered[ordered %in% statuses]

  colours <- fixed[ordered]
  colours[ordered %in% others] <- "#B84A9E"
  purrr::set_names(unname(colours), ordered)
}


#' Shared ggplot theme for the report
#'
#' @return (theme) A minimal theme with recessive grid lines and a bottom
#'   legend.
theme_report <- function() {
  palette <- report_palette()

  ggplot2::theme_minimal(
    base_size = 10,
    base_family = "Roboto"
  ) +
    ggplot2::theme(
      text = ggplot2::element_text(colour = palette$ink),
      panel.grid.major.y = ggplot2::element_blank(),
      panel.grid.minor = ggplot2::element_blank(),
      panel.grid.major.x = ggplot2::element_line(colour = palette$grid),
      legend.position = "bottom",
      legend.title = ggplot2::element_blank(),
      strip.text = ggplot2::element_text(
        face = "bold",
        hjust = 0
      ),
      plot.title.position = "plot"
    )
}


#' A placeholder chart for empty data
#'
#' @param message (String) Text to show.
#'
#' @return (ggplot) A blank chart with `message`.
#' @noRd
plot_placeholder <- function(message) {
  ggplot2::ggplot() +
    ggplot2::annotate(
      geom = "text",
      x = 0,
      y = 0,
      label = message,
      colour = report_palette()$ink,
      family = "Roboto"
    ) +
    ggplot2::theme_void()
}


#' Plot response rates for every element
#'
#' @description The summary chart: the share of required clients who gave a
#'   valid response, per element and stage. Non-response categories are
#'   merged; the detail sections break them down.
#'
#'   Elements are grouped by the HMIS file they come from, in the order of
#'   the HMIS CSV specifications, and listed within each file in the fixed
#'   order of [summary_element_order()], so every report reads the same.
#'   Each bar sits on a light track that marks 100%. A stage at which an element
#'   is not collected gets a grey bar saying so, so it cannot be mistaken
#'   for a missing value.
#'
#' @param rates (Data frame) Output of [summarise_response_rates()].
#'
#' @return (ggplot) Horizontal bars, files in rows and stages in columns.
plot_response_rates <- function(rates) {
  if (nrow(rates) == 0) {
    return(plot_placeholder(message = "No records in this period"))
  }

  palette <- report_palette()
  stage_names <- c(entry = "Project start", exit = "Project exit")
  file_names <- summary_file_names(files = rates$file)

  # An element can come from different files at entry and exit (Living
  # Situation), so a row is keyed by file and label. Elements missing from
  # the fixed order go last in their file. ggplot draws the first level at
  # the bottom, so the order is reversed.
  row_order <- rates |>
    dplyr::distinct(file, element, label) |>
    dplyr::left_join(
      y = summary_element_order(),
      by = c("file", "element")
    ) |>
    dplyr::arrange(file, position, label) |>
    dplyr::mutate(row = paste(file, label, sep = "|")) |>
    dplyr::pull(row) |>
    rev()

  plot_data <- rates |>
    tidyr::complete(
      tidyr::nesting(file, label),
      stage = names(stage_names)
    ) |>
    dplyr::mutate(
      collected = !is.na(n_total),
      row = factor(
        paste(file, label, sep = "|"),
        levels = row_order
      ),
      file = factor(
        file_names[file],
        levels = file_names
      ),
      stage = factor(
        stage_names[stage],
        levels = stage_names
      ),
      bar_label = dplyr::case_when(
        !collected ~ "Not collected",
        n_total == 0 ~ "No clients",
        .default = paste0(
          scales::percent(pct_response, accuracy = 1),
          " (",
          n_response,
          "/",
          n_total,
          ")"
        )
      )
    )
  collected <- dplyr::filter(plot_data, collected)
  not_collected <- dplyr::filter(plot_data, !collected)

  ggplot2::ggplot(
    mapping = ggplot2::aes(y = row)
  ) +
    ggplot2::geom_col(
      data = collected,
      mapping = ggplot2::aes(x = 1),
      fill = palette$lighter_blue,
      width = 0.7
    ) +
    ggplot2::geom_col(
      data = collected,
      mapping = ggplot2::aes(x = pct_response),
      fill = status_colours(statuses = response_label())[[1]],
      width = 0.7
    ) +
    ggplot2::geom_text(
      data = collected,
      mapping = ggplot2::aes(
        x = 1.04,
        label = bar_label
      ),
      hjust = 0,
      size = 2.6,
      colour = palette$ink,
      family = "Roboto"
    ) +
    ggplot2::geom_col(
      data = not_collected,
      mapping = ggplot2::aes(x = 1),
      fill = palette$grid,
      width = 0.7
    ) +
    ggplot2::geom_text(
      data = not_collected,
      mapping = ggplot2::aes(
        x = 0.5,
        label = bar_label
      ),
      size = 2.4,
      fontface = "italic",
      colour = "#757575",
      family = "Roboto"
    ) +
    ggplot2::facet_grid(
      rows = ggplot2::vars(file),
      cols = ggplot2::vars(stage),
      scales = "free_y",
      space = "free_y",
      switch = "y"
    ) +
    ggplot2::scale_x_continuous(
      labels = scales::label_percent(),
      breaks = c(0, 0.5, 1),
      limits = c(0, 1.75),
      expand = ggplot2::expansion(mult = c(0, 0))
    ) +
    ggplot2::scale_y_discrete(
      labels = function(row) stringr::str_remove(row, pattern = "^[^|]*\\|")
    ) +
    ggplot2::labs(
      x = NULL,
      y = NULL
    ) +
    theme_report() +
    ggplot2::theme(
      strip.placement = "outside",
      strip.text.y.left = ggplot2::element_text(
        angle = 0,
        hjust = 0,
        vjust = 1,
        face = "bold"
      ),
      panel.spacing.y = grid::unit(0.6, "lines"),
      panel.grid.major.x = ggplot2::element_blank()
    )
}


#' Plot the response rates of the elements in one HMIS file
#'
#' @description The overview chart at the start of a data element group
#'   (e.g. Health Conditions and Disabilities): one row per element in
#'   `file` and one panel per stage, each bar the share of required clients
#'   who gave a complete answer, labelled with the percent and `n/N`. It is
#'   the file's slice of [plot_response_rates()], drawn alone so the group's
#'   elements can be compared before their detail sections. Elements keep
#'   the order of `rates`, which is the registry order, and so the order of
#'   the detail sections that follow. The counts are in
#'   [table_file_response_rates()].
#'
#' @param rates (Data frame) Output of [summarise_response_rates()].
#' @param file (String) HMIS file, e.g. `"Disabilities.csv"`.
#' @param elements (Character or `NULL`) Element IDs to keep when the
#'   group is only part of `file` (e.g. the Health Status elements of
#'   `HealthAndDV.csv`); `NULL` keeps every element of `file`.
#'
#' @return (ggplot) Horizontal bars, elements in rows and stages in
#'   columns; or a placeholder when `rates` has no rows for `file`.
plot_file_response_rates <- function(rates, file, elements = NULL) {
  rates <- filter_element_group(
    data = rates,
    file = file,
    elements = elements
  )

  if (nrow(rates) == 0) {
    return(plot_placeholder(message = "No records in this period"))
  }

  palette <- report_palette()
  stage_names <- c(entry = "Project start", exit = "Project exit")

  # ggplot draws the first level at the bottom, so the order is reversed
  label_order <- rev(unique(rates$label))

  plot_data <- rates |>
    tidyr::complete(
      label,
      stage = names(stage_names)
    ) |>
    dplyr::mutate(
      collected = !is.na(n_total),
      label = factor(
        label,
        levels = label_order
      ),
      stage = factor(
        stage_names[stage],
        levels = stage_names
      ),
      bar_label = dplyr::case_when(
        !collected ~ "Not collected",
        n_total == 0 ~ "No clients",
        .default = paste0(
          scales::percent(pct_response, accuracy = 1),
          " (",
          n_response,
          "/",
          n_total,
          ")"
        )
      )
    )
  collected <- dplyr::filter(plot_data, collected)
  not_collected <- dplyr::filter(plot_data, !collected)

  ggplot2::ggplot(
    mapping = ggplot2::aes(y = label)
  ) +
    ggplot2::geom_col(
      data = collected,
      mapping = ggplot2::aes(x = 1),
      fill = palette$lighter_blue,
      width = 0.7
    ) +
    ggplot2::geom_col(
      data = collected,
      mapping = ggplot2::aes(x = pct_response),
      fill = status_colours(statuses = response_label())[[1]],
      width = 0.7
    ) +
    ggplot2::geom_text(
      data = collected,
      mapping = ggplot2::aes(
        x = 1.04,
        label = bar_label
      ),
      hjust = 0,
      size = 2.6,
      colour = palette$ink,
      family = "Roboto"
    ) +
    ggplot2::geom_col(
      data = not_collected,
      mapping = ggplot2::aes(x = 1),
      fill = palette$grid,
      width = 0.7
    ) +
    ggplot2::geom_text(
      data = not_collected,
      mapping = ggplot2::aes(
        x = 0.5,
        label = bar_label
      ),
      size = 2.4,
      fontface = "italic",
      colour = "#757575",
      family = "Roboto"
    ) +
    ggplot2::facet_grid(
      cols = ggplot2::vars(stage)
    ) +
    ggplot2::scale_x_continuous(
      labels = scales::label_percent(),
      breaks = c(0, 0.5, 1),
      limits = c(0, 1.6),
      expand = ggplot2::expansion(mult = c(0, 0))
    ) +
    ggplot2::labs(
      x = NULL,
      y = NULL
    ) +
    theme_report() +
    ggplot2::theme(
      panel.grid.major.x = ggplot2::element_blank()
    )
}


#' Plot how many of a file's questions each required client answered
#'
#' @description The record completeness chart of a data element group's
#'   overview: one horizontal bar per category of
#'   [count_record_completeness()], as a share of the clients required to
#'   answer, in one panel per stage. Complete records are in the response
#'   blue, partial ones in light blue, and *None answered* in the
#'   *Data not collected* red. Every category gets a bar even at zero, so
#'   an empty partial row shows the gaps are not scattered. The counts are
#'   in [table_record_completeness()].
#'
#' @inheritParams count_record_completeness
#'
#' @return (ggplot) Horizontal bars, stages in rows; or a placeholder when
#'   no client was required to answer.
plot_record_completeness <- function(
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
    return(plot_placeholder(message = "No client was asked these questions in this period"))
  }

  palette <- report_palette()
  categories <- levels(counts$category)
  n_categories <- length(categories)
  stage_names <- c(entry = "Project start", exit = "Project exit")
  stage_totals <- dplyr::distinct(counts, stage, n_total)
  stage_labels <- paste0(
    stage_names[stage_totals$stage],
    " (N = ",
    stage_totals$n_total,
    ")"
  ) |>
    purrr::set_names(stage_totals$stage)

  fills <- c(
    status_colours(statuses = response_label())[[1]],
    rep(palette$light_blue, n_categories - 2),
    status_colours(statuses = "Data not collected")[[1]]
  ) |>
    purrr::set_names(categories)

  # ggplot draws the first level at the bottom, so the order is reversed
  plot_data <- counts |>
    dplyr::mutate(
      category = factor(
        category,
        levels = rev(categories)
      ),
      stage = factor(
        stage_labels[stage],
        levels = stage_labels
      ),
      pct = dplyr::coalesce(pct, 0),
      bar_label = scales::percent(pct, accuracy = 1)
    )

  ggplot2::ggplot(
    data = plot_data,
    mapping = ggplot2::aes(
      x = pct,
      y = category
    )
  ) +
    ggplot2::geom_col(
      mapping = ggplot2::aes(fill = category),
      width = 0.7
    ) +
    ggplot2::geom_text(
      mapping = ggplot2::aes(label = bar_label),
      hjust = -0.15,
      size = 2.6,
      colour = palette$ink,
      family = "Roboto"
    ) +
    ggplot2::facet_wrap(
      facets = ggplot2::vars(stage),
      ncol = 1
    ) +
    ggplot2::scale_fill_manual(
      values = fills,
      guide = "none"
    ) +
    ggplot2::scale_x_continuous(
      labels = scales::label_percent(),
      breaks = seq(from = 0, to = 1, by = 0.25),
      limits = c(0, 1.08),
      expand = ggplot2::expansion(mult = c(0, 0))
    ) +
    ggplot2::labs(
      x = "Share of clients required to answer",
      y = NULL
    ) +
    theme_report() +
    ggplot2::theme(
      strip.text = ggplot2::element_text(
        hjust = 0,
        face = "bold"
      )
    )
}


#' Short names of the HMIS files in the summary charts
#'
#' @description Short, wrapped file names leave the bars room on a portrait
#'   page. Files are in the order of the HMIS CSV specifications; any other
#'   file goes last, under its own name.
#'
#' @param files (Character) Files present in the data.
#'
#' @return (Character) Display names named by file, in display order.
#' @noRd
summary_file_names <- function(files) {
  fixed <- c(
    "Client.csv" = "Client",
    "Enrollment.csv" = "Enrollment",
    "IncomeBenefits.csv" = "Income\nBenefits",
    "Disabilities.csv" = "Disabilities",
    "HealthAndDV.csv" = "Health and\nDomestic\nViolence",
    "EmploymentEducation.csv" = "Employment\nEducation",
    "Exit.csv" = "Exit"
  )
  others <- sort(setdiff(unique(files), names(fixed)))

  c(
    fixed,
    purrr::set_names(others)
  )
}


#' Compare response rates across grantees
#'
#' @description The grantee comparison of the All Grantees report: a
#'   heatmap with one row per element and stage and one column per grantee,
#'   All Grantees first. Each cell gives the percent of required clients
#'   who gave a complete answer and, below it, the count behind it
#'   (`41/50`), because each element has its own denominator and a percent
#'   from a few clients can swing widely. Cells shade from light to the
#'   response blue; a grantee with no required clients gets a grey cell with
#'   a dash.
#'
#'   Rows exist only for the stages at which an element is collected (the
#'   registry has no others), grouped by HMIS file in the order of
#'   [plot_response_rates()]. All rows do not fit one page with the counts,
#'   so each figure draws the files in `files`.
#'
#' @param rates (Data frame) Output of [summarise_response_rates_by_grantee()].
#' @param files (Character) HMIS files to draw, e.g. `"Client.csv"`.
#'
#' @return (ggplot) A heatmap, files in rows and grantees in columns; or a
#'   placeholder when `rates` has no rows for `files`.
plot_grantee_comparison <- function(rates, files) {
  rates <- dplyr::filter(rates, file %in% files)

  if (nrow(rates) == 0) {
    return(plot_placeholder(message = "No records in this period"))
  }

  palette <- report_palette()
  response_blue <- status_colours(statuses = response_label())[[1]]
  file_names <- summary_file_names(files = rates$file)
  file_names <- stringr::str_replace_all(file_names, pattern = "\n", " ") |>
    purrr::set_names(names(file_names))
  stage_names <- c(entry = "Start", exit = "Exit")

  # ggplot draws the first level at the bottom, so the order is reversed
  row_order <- rates |>
    dplyr::distinct(file, element, label, stage) |>
    dplyr::left_join(
      y = summary_element_order(),
      by = c("file", "element")
    ) |>
    dplyr::mutate(
      file_position = match(file, names(file_names)),
      stage_position = match(stage, names(stage_names))
    ) |>
    dplyr::arrange(file_position, position, label, stage_position) |>
    dplyr::mutate(row = paste(file, label, stage_names[stage], sep = "|")) |>
    dplyr::pull(row) |>
    rev()

  grantee_levels <- unique(rates$grantee)

  plot_data <- rates |>
    dplyr::mutate(
      row = factor(
        paste(file, label, stage_names[stage], sep = "|"),
        levels = row_order
      ),
      file = factor(
        file_names[file],
        levels = file_names
      ),
      grantee = factor(
        grantee,
        levels = grantee_levels,
        labels = stringr::str_wrap(grantee_levels, width = 24)
      ),
      has_clients = n_total > 0,
      fill = dplyr::if_else(has_clients, pct_response, NA_real_),
      pct_label = dplyr::if_else(
        has_clients,
        scales::percent(pct_response, accuracy = 1),
        "\u2013"
      ),
      count_label = dplyr::if_else(
        has_clients,
        paste0(n_response, "/", n_total),
        ""
      ),
      text_colour = dplyr::if_else(
        has_clients & pct_response >= 0.7,
        "white",
        palette$ink
      )
    )

  ggplot2::ggplot(
    data = plot_data,
    mapping = ggplot2::aes(
      x = grantee,
      y = row
    )
  ) +
    ggplot2::geom_tile(
      mapping = ggplot2::aes(fill = fill),
      colour = "white",
      linewidth = 0.6
    ) +
    ggplot2::geom_text(
      mapping = ggplot2::aes(
        label = pct_label,
        colour = text_colour
      ),
      nudge_y = 0.17,
      size = 2.3,
      fontface = "bold",
      family = "Roboto"
    ) +
    ggplot2::geom_text(
      mapping = ggplot2::aes(
        label = count_label,
        colour = text_colour
      ),
      nudge_y = -0.22,
      size = 1.8,
      family = "Roboto"
    ) +
    ggplot2::facet_grid(
      rows = ggplot2::vars(file),
      scales = "free_y",
      space = "free_y",
      switch = "y"
    ) +
    ggplot2::scale_fill_gradient(
      low = palette$lighter_blue,
      high = response_blue,
      limits = c(0, 1),
      na.value = palette$grid,
      guide = "none"
    ) +
    ggplot2::scale_colour_identity() +
    ggplot2::scale_x_discrete(
      position = "top",
      expand = ggplot2::expansion(add = 0)
    ) +
    ggplot2::scale_y_discrete(
      labels = function(row) grantee_comparison_row_label(row = row),
      expand = ggplot2::expansion(add = 0)
    ) +
    ggplot2::labs(
      x = NULL,
      y = NULL
    ) +
    theme_report() +
    ggplot2::theme(
      axis.text.x.top = ggplot2::element_text(
        angle = 90,
        hjust = 0,
        vjust = 0.5,
        size = 7,
        lineheight = 0.9
      ),
      axis.text.y = ggplot2::element_text(size = 7.5),
      panel.grid.major.x = ggplot2::element_blank(),
      strip.placement = "outside",
      strip.text.y.left = ggplot2::element_text(
        angle = 90,
        hjust = 0.5,
        face = "bold"
      ),
      panel.spacing.y = grid::unit(0.5, "lines")
    )
}


#' Label a row of the grantee comparison
#'
#' @param row (Character) Row keys, `file|label|stage`.
#'
#' @return (Character) `label · stage`, e.g. "SSN · Start".
#' @noRd
grantee_comparison_row_label <- function(row) {
  parts <- stringr::str_split_fixed(row, pattern = "\\|", n = 3)
  paste0(parts[, 2], " \u00b7 ", parts[, 3])
}


#' Write the per-grantee summary charts of the All Grantees report
#'
#' @description One heading and one [plot_response_rates()] chart per
#'   grantee, each on its own page, as knitr chunks for `knitr::knit_child()`.
#'   Each chart needs its own label and caption, which a chunk cannot vary in
#'   a loop, so the chunks are written out. They read `rates_by_grantee`,
#'   the output of [summarise_response_rates_by_grantee()], from the
#'   report's environment.
#'
#' @param grantees (List) Output of [reported_grantees()].
#'
#' @return (String) Quarto Markdown with one chunk per grantee.
grantee_summary_chunks <- function(grantees) {
  names <- purrr::map_chr(grantees, "name")
  slugs <- names |>
    stringr::str_to_lower() |>
    stringr::str_replace_all(pattern = "[^a-z0-9]+", replacement = "-") |>
    stringr::str_remove_all(pattern = "^-|-$")

  chunks <- glue::glue(
    "```{{=typst}}",
    "#pagebreak()",
    "```",
    "",
    "### {names}",
    "",
    "```{{r}}",
    "#| label: fig-response-rates-{slugs}",
    "#| fig-cap: \"Percent of Clients Who Gave a Complete Answer to Each Question at {stringr::str_replace_all(names, '\"', '')}\"",
    "#| fig-height: 8.2",
    "rates_by_grantee |>",
    "    dplyr::filter(grantee == {encodeString(names, quote = '\"')}) |>",
    "    plot_response_rates()",
    "```",
    .sep = "\n"
  )

  paste(chunks, collapse = "\n\n")
}


#' Order of the elements in the summary chart
#'
#' @description The top-to-bottom order of the elements within each HMIS
#'   file in [plot_response_rates()], as agreed with COHHIO. A fixed order
#'   keeps the chart comparable across grantees and quarters.
#'
#' @return (Data frame) `file`, `element`, and `position` (Integer, 1 at
#'   the top of its file).
#' @noRd
summary_element_order <- function() {
  order <- list(
    "Client.csv" = c(
      "ssn",
      "date_of_birth",
      "race_and_ethnicity",
      "sex",
      "veteran_status"
    ),
    "Enrollment.csv" = c(
      "relationship_to_ho_h",
      "living_situation",
      "referral_source",
      "former_ward_juvenile_justice",
      "former_ward_child_welfare"
    ),
    "IncomeBenefits.csv" = c(
      "income_from_any_source",
      "benefits_from_any_source",
      "insurance_from_any_source"
    ),
    "Disabilities.csv" = c(
      "chronic_health_condition",
      "developmental_disability",
      "hiv_aids",
      "mental_health_disorder",
      "physical_disability",
      "substance_use_disorder"
    ),
    "HealthAndDV.csv" = c(
      "general_health_status",
      "dental_health_status",
      "mental_health_status",
      "pregnancy_status",
      "domestic_violence_survivor"
    ),
    "EmploymentEducation.csv" = c(
      "employed",
      "school_status",
      "last_grade_completed"
    ),
    "Exit.csv" = c(
      "living_situation",
      "exchange_for_sex",
      "work_place_violence_threats",
      "workplace_promise_difference",
      "counseling_received",
      "project_completion_status",
      "destination_safe_worker",
      "destination_safe_client"
    )
  )

  tibble::enframe(
    order,
    name = "file",
    value = "element"
  ) |>
    tidyr::unnest(cols = element) |>
    dplyr::mutate(
      position = dplyr::row_number(),
      .by = file
    )
}


#' Plot the distribution of one element's responses
#'
#' @description The detail chart: one horizontal bar per value the element
#'   can take, as a share of the clients required to answer at that stage,
#'   so the reader sees what the answers given were as well as how many
#'   were missing. Valid answers come first, most common first (or in scale
#'   order, see [ordinal_elements()]), in the response blue; the
#'   non-response categories follow in their status colours from
#'   [status_colours()], *Data not collected* last. Every value gets a bar,
#'   labelled 0% when no client gave it, so readers know for sure there are
#'   none; the exception is a stage with more valid values than
#'   [max_values_with_zeros()], whose chart leaves out the values nobody
#'   gave, as its table does. Stages are stacked panels, one per collection
#'   point, each with its own list of values (Living Situation is recorded
#'   as the destination at exit). The counts are in
#'   [table_element_responses()].
#'
#'   An element whose lists are too long to fit both stages on one page
#'   (Living Situation, about 25 values at each stage) is drawn one stage
#'   per chart, with `stage`.
#'
#' @inheritParams table_element_responses
#' @param stage (String) Optional `"entry"` or `"exit"`, to draw one stage.
#'
#' @return (ggplot) Horizontal bars, stages in rows; or a placeholder when
#'   no client was asked.
plot_element_responses <- function(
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
    return(plot_placeholder(message = "No client was asked this question in this period"))
  }

  palette <- report_palette()
  stage_names <- c(entry = "Project start", exit = "Project exit")
  colours <- status_colours(
    statuses = c(
      response_label(),
      as.character(long$response_value[!long$is_response])
    )
  )

  # ggplot draws the first level at the bottom, so the order is reversed
  plot_data <- chart_values(long = long) |>
    dplyr::mutate(
      fill_status = dplyr::if_else(
        is_response,
        response_label(),
        as.character(response_value)
      ),
      response_value = factor(
        response_value,
        levels = rev(levels(response_value))
      ),
      stage = factor(
        paste0(stage_names[stage], " (N = ", n_total, ")"),
        levels = unique(paste0(stage_names[stage], " (N = ", n_total, ")"))
      ),
      bar_label = scales::percent(pct, accuracy = 1)
    )

  ggplot2::ggplot(
    data = plot_data,
    mapping = ggplot2::aes(
      x = pct,
      y = response_value
    )
  ) +
    ggplot2::geom_col(
      mapping = ggplot2::aes(fill = fill_status),
      width = 0.7
    ) +
    ggplot2::geom_text(
      mapping = ggplot2::aes(label = bar_label),
      hjust = -0.15,
      size = 2.6,
      colour = palette$ink,
      family = "Roboto"
    ) +
    # Stage names sit above each panel rather than beside it, which leaves
    # the bars the width of the page; each panel is as tall as its list
    ggplot2::facet_wrap(
      facets = ggplot2::vars(stage),
      ncol = 1,
      scales = "free_y",
      space = "free_y"
    ) +
    ggplot2::scale_fill_manual(
      values = colours,
      guide = "none"
    ) +
    ggplot2::scale_x_continuous(
      labels = scales::label_percent(),
      breaks = seq(from = 0, to = 1, by = 0.25),
      limits = c(0, 1.12),
      expand = ggplot2::expansion(mult = c(0, 0))
    ) +
    ggplot2::scale_y_discrete(
      labels = function(value) stringr::str_wrap(value, width = 55)
    ) +
    ggplot2::labs(
      x = "Share of clients required to answer",
      y = NULL
    ) +
    theme_report() +
    ggplot2::theme(
      panel.spacing.y = grid::unit(0.8, "lines")
    )
}


#' Plot the share of entries that selected each race and ethnicity category
#'
#' @description One horizontal bar per category, most common first, as a
#'   share of all entries required to answer (see
#'   [count_ethnicity_categories()]). An entry that selected several
#'   categories counts under each, so the bars can add up to more than
#'   100%. Every category gets a bar, even at zero. The counts are in
#'   [table_ethnicity_categories()].
#'
#' @inheritParams count_ethnicity_categories
#'
#' @return (ggplot) Horizontal bars, or a placeholder when no entry was
#'   required to answer.
plot_ethnicity_categories <- function(responses, check_inputs) {
  counts <- count_ethnicity_categories(
    responses = responses,
    check_inputs = check_inputs
  )

  if (is.null(counts)) {
    return(plot_placeholder(message = "No client was asked this question in this period"))
  }

  # ggplot draws the first level at the bottom, so the order is reversed
  plot_data <- counts |>
    dplyr::mutate(
      ethnicity = factor(
        ethnicity,
        levels = rev(levels(ethnicity))
      ),
      bar_label = scales::percent(pct, accuracy = 1)
    )

  ggplot2::ggplot(
    data = plot_data,
    mapping = ggplot2::aes(
      x = pct,
      y = ethnicity
    )
  ) +
    ggplot2::geom_col(
      fill = status_colours(statuses = response_label())[[1]],
      width = 0.7
    ) +
    ggplot2::geom_text(
      mapping = ggplot2::aes(label = bar_label),
      hjust = -0.15,
      size = 2.6,
      colour = report_palette()$ink,
      family = "Roboto"
    ) +
    ggplot2::scale_x_continuous(
      labels = scales::label_percent(),
      breaks = seq(from = 0, to = 1, by = 0.25),
      limits = c(0, 1.12),
      expand = ggplot2::expansion(mult = c(0, 0))
    ) +
    ggplot2::scale_y_discrete(
      labels = function(value) stringr::str_wrap(value, width = 55)
    ) +
    ggplot2::labs(
      x = paste0(
        "Share of clients required to answer (N = ",
        counts$n_total[[1]],
        ")"
      ),
      y = NULL
    ) +
    theme_report()
}


#' Height of an element's detail chart
#'
#' @description The chart in [plot_element_responses()] has one bar per
#'   value and stage, so its height grows with the number of values rather
#'   than squeezing the bars of a long list such as Living Situation. Long
#'   value labels wrap onto a second line and get the room for it. The
#'   height is capped so the chart fits on a page.
#'
#' @inheritParams plot_element_responses
#'
#' @return (Numeric) The figure height in inches.
element_figure_height <- function(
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
    return(0.8)
  }

  bars <- chart_values(long = long)
  lines <- sum(
    stringr::str_count(
      stringr::str_wrap(as.character(bars$response_value), width = 55),
      pattern = "\n"
    ) +
      1
  )
  n_stages <- dplyr::n_distinct(bars$stage)

  # Capped at what fits below a section heading on a portrait page
  min(0.6 + 0.35 * n_stages + 0.2 * lines, 8.5)
}


#' The values an element's detail chart shows
#'
#' @description Drops the values a stage does not use and, for a stage
#'   with more valid values than [max_values_with_zeros()], the valid values
#'   nobody gave (see [plot_element_responses()]). Non-responses are always
#'   kept.
#'
#' @param long (Data frame) Output of [count_element_values()].
#'
#' @return (Data frame) The rows of `long` to draw.
#' @noRd
chart_values <- function(long) {
  long |>
    dplyr::filter(!is.na(n)) |>
    dplyr::mutate(
      n_valid = sum(is_response),
      .by = stage
    ) |>
    dplyr::filter(
      !is_response | n > 0 | n_valid <= max_values_with_zeros()
    ) |>
    dplyr::select(-n_valid)
}


#' Plot the length of stay of the period's exits
#'
#' @description One horizontal bar per bin of [length_of_stay_bins()],
#'   shortest at the top, counting exits. Every bin gets a bar, labelled
#'   with zero when empty, so the chart reads the same in every report. A
#'   note under the chart says each interval includes its lower bound and
#'   excludes its upper one, which the labels alone leave unclear.
#'
#' @param length_of_stay (Data frame) Output of
#'   [compute_length_of_stay()].
#'
#' @return (ggplot) Horizontal bars, or a placeholder when no exit has a
#'   valid length of stay.
plot_length_of_stay <- function(length_of_stay) {
  if (nrow(length_of_stay) == 0) {
    return(plot_placeholder(message = "No exits in this period"))
  }

  bins <- length_of_stay_bins()
  plot_data <- length_of_stay |>
    dplyr::count(bin, .drop = FALSE) |>
    dplyr::mutate(
      pct = n / sum(n),
      bar_label = paste0(n, " (", scales::percent(pct, accuracy = 1), ")"),
      # ggplot draws the first level at the bottom, so the order is reversed
      bin = factor(bin, levels = rev(bins))
    )

  ggplot2::ggplot(
    data = plot_data,
    mapping = ggplot2::aes(
      x = n,
      y = bin
    )
  ) +
    ggplot2::geom_col(
      fill = status_colours(statuses = response_label())[[1]],
      width = 0.7
    ) +
    ggplot2::geom_text(
      mapping = ggplot2::aes(label = bar_label),
      hjust = -0.1,
      size = 2.6,
      colour = report_palette()$ink,
      family = "Roboto"
    ) +
    ggplot2::scale_x_continuous(
      breaks = scales::breaks_pretty(),
      labels = scales::label_number(accuracy = 1),
      expand = ggplot2::expansion(mult = c(0, 0.15))
    ) +
    ggplot2::labs(
      x = "Exits",
      y = NULL,
      caption = paste(
        "Each interval includes its lower bound and excludes its upper",
        "bound: a stay of exactly 3 months is counted in \"3 to 6 months\"."
      )
    ) +
    theme_report() +
    ggplot2::theme(
      plot.caption = ggplot2::element_text(
        hjust = 0,
        size = 7,
        colour = report_palette()$muted
      ),
      plot.caption.position = "plot"
    )
}


#' Describe the range of ages at project start
#'
#' @description A sentence giving the youngest and oldest age at entry, in
#'   whole years, so the reader can sense-check the dates of birth recorded.
#'
#' @inheritParams table_ssn_length
#'
#' @return (String) E.g. "Clients reported ages ranging from 14 to 24
#'   years.", or a sentence saying there are no dates of birth.
describe_age_range <- function(check_inputs) {
  ages <- check_inputs$enrollment_client$age
  ages <- floor(ages[!is.na(ages)])

  if (length(ages) == 0) {
    return("No client has a date of birth in this period.")
  }

  if (min(ages) == max(ages)) {
    return(paste0("All clients reported an age of ", min(ages), " years."))
  }

  glue::glue(
    "Clients reported ages ranging from {min(ages)} to {max(ages)} years."
  ) |>
    as.character()
}


#' Diagram how the period's enrollments and exits relate
#'
#' @description A Mermaid flowchart beside [describe_population()]: the
#'   enrollments that started in the period split into those that also
#'   exited and those still enrolled at its end, and the exits combine the
#'   enrollments that exited with those that started before the period. A
#'   branch with no enrollments is left out, and so are the enrollments
#'   started in the period when there are none; the exits always show.
#'   The two totals also give, in smaller text, how many were adults and
#'   heads of household and/or adults (exits: heads of household and/or
#'   adults only), the groups some elements are collected for; a group
#'   with none is left out.
#'   The counts change by grantee, so the diagram is written by a function
#'   and printed from a `results: asis` chunk, which Quarto then renders as
#'   a `{mermaid}` cell with its own label and caption.
#'
#' @param counts (Data frame) Output of [summarise_population()].
#'
#' @return (String) A fenced `{mermaid}` cell labelled
#'   `fig-population-flow`.
diagram_population <- function(counts) {
  n_still_enrolled <- counts$n_entries - counts$n_entries_exited
  n_label <- function(n, singular, plural, rest) {
    noun <- if (n == 1) singular else plural
    glue::glue("<b>{n}</b> {noun}<br/>{rest}")
  }
  palette <- report_palette()
  group_line <- function(n, singular, plural) {
    if (n == 0) {
      return(NULL)
    }
    noun <- if (n == 1) singular else plural
    glue::glue("<b>{n}</b> {noun}")
  }
  breakdown <- function(...) {
    lines <- c(...)
    if (length(lines) == 0) {
      return("")
    }
    glue::glue(
      "<hr style='border:0;margin:6px 0'/>",
      "<span style='font-size:13px'>",
      "{paste(lines, collapse = '<br/>')}</span>"
    )
  }
  hoh_and_or_adult_line <- function(n) {
    group_line(
      n = n,
      singular = "head of household<br/>and/or adult",
      plural = "heads of household<br/>and/or adults"
    )
  }

  nodes <- c(
    entries = paste0(
      n_label(
        n = counts$n_entries,
        singular = "enrollment",
        plural = "enrollments",
        rest = "started in the period"
      ),
      breakdown(
        group_line(
          n = counts$n_adults_entry,
          singular = "adult",
          plural = "adults"
        ),
        hoh_and_or_adult_line(n = counts$n_hoh_and_or_adult_entry)
      )
    ),
    exited = n_label(
      n = counts$n_entries_exited,
      singular = "enrollment",
      plural = "enrollments",
      rest = "also exited in the period"
    ),
    still_enrolled = n_label(
      n = n_still_enrolled,
      singular = "enrollment",
      plural = "enrollments",
      rest = "not yet exited"
    ),
    before = n_label(
      n = counts$n_exits_entered_before,
      singular = "enrollment",
      plural = "enrollments",
      rest = "started before the period"
    ),
    exits = paste0(
      n_label(
        n = counts$n_exits,
        singular = "exit",
        plural = "exits",
        rest = "in the period"
      ),
      breakdown(hoh_and_or_adult_line(n = counts$n_hoh_and_or_adult_exit))
    )
  )
  edges <- tibble::tribble(
    ~from     , ~to              , ~n                              ,
    "entries" , "exited"         , counts$n_entries_exited         ,
    "entries" , "still_enrolled" , n_still_enrolled                ,
    "exited"  , "exits"          , counts$n_entries_exited         ,
    "before"  , "exits"          , counts$n_exits_entered_before
  ) |>
    dplyr::filter(n > 0)

  always_shown <- if (counts$n_entries > 0) c("entries", "exits") else "exits"
  shown <- names(nodes) %in% c(always_shown, edges$from, edges$to)
  nodes <- nodes[shown]
  totals <- intersect(names(nodes), c("entries", "exits"))
  parts <- setdiff(names(nodes), totals)

  paste(
    c(
      "```{mermaid}",
      "%%| label: fig-population-flow",
      "%%| fig-cap: \"Enrollments and exits during the period\"",
      "%%| fig-width: 5.5",
      "flowchart LR",
      glue::glue("  {names(nodes)}[\"{nodes}\"]"),
      glue::glue("  {edges$from} --> {edges$to}"),
      glue::glue(
        "  classDef total fill:{palette$navy_blue},",
        "stroke:{palette$navy_blue},color:#FFFFFF"
      ),
      glue::glue(
        "  classDef part fill:{palette$lighter_blue},",
        "stroke:{palette$light_blue},color:{palette$ink}"
      ),
      glue::glue("  class {paste(totals, collapse = ',')} total"),
      if (length(parts) > 0) {
        glue::glue("  class {paste(parts, collapse = ',')} part")
      },
      "```"
    ),
    collapse = "\n"
  )
}
