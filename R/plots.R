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
  # Short, wrapped file names leave the bars room on a portrait page
  file_names <- c(
    "Client.csv" = "Client",
    "Enrollment.csv" = "Enrollment",
    "IncomeBenefits.csv" = "Income\nBenefits",
    "Disabilities.csv" = "Disabilities",
    "HealthAndDV.csv" = "Health and\nDomestic\nViolence",
    "EmploymentEducation.csv" = "Employment\nEducation",
    "Exit.csv" = "Exit"
  )
  other_files <- sort(setdiff(unique(rates$file), names(file_names)))
  file_names <- c(
    file_names,
    purrr::set_names(other_files)
  )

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
