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
    grid = "#E5E5E5"
  )
}


#' Colours and order of response statuses
#'
#' @description A fixed colour per status, so a status keeps its colour in
#'   every chart. *Client provided a response* takes the report's main
#'   blue; the non-response categories run amber to red in order of
#'   severity, with any element-specific non-response (e.g. *Worker does not
#'   know*) in magenta between *Client prefers not to answer* and *Data not
#'   collected*; *Missing data record* is a neutral grey because it marks an
#'   absence rather than an answer. The five coloured slots were checked for
#'   colour-vision separation; every chart pairs them with a legend and a
#'   count table.
#'
#' @param statuses (Character) Statuses present in the data.
#'
#' @return (Character) Hex colours named by status, in stacking order.
status_colours <- function(statuses) {
  fixed <- c(
    "Client provided a response" = "#2F70C8",
    "Client doesn't know" = "#E0A82A",
    "Client prefers not to answer" = "#D9602A",
    "Data not collected" = "#A3252A",
    "Missing data record" = "#9E9E9E"
  )
  statuses <- unique(statuses)
  others <- sort(setdiff(statuses, names(fixed)))

  ordered <- c(
    names(fixed)[1:3],
    others,
    names(fixed)[4:5]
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
#'   merged; the detail sections break them down. Elements are sorted with
#'   the lowest rate at the top, so the weakest elements are seen first.
#'
#' @param rates (Data frame) Output of [summarise_response_rates()].
#'
#' @return (ggplot) Horizontal bars faceted by stage.
plot_response_rates <- function(rates) {
  if (nrow(rates) == 0) {
    return(plot_placeholder(message = "No records in this period"))
  }

  element_order <- rates |>
    dplyr::summarise(
      lowest_rate = min(pct_response),
      .by = label
    ) |>
    dplyr::arrange(dplyr::desc(lowest_rate), label) |>
    dplyr::pull(label)

  plot_data <- rates |>
    dplyr::mutate(
      label = factor(label, levels = element_order),
      stage = factor(
        stage,
        levels = c("entry", "exit"),
        labels = c("Project start", "Project exit")
      ),
      bar_label = dplyr::if_else(
        n_total == 0,
        "No clients",
        paste0(
          scales::percent(pct_response, accuracy = 1),
          " (",
          n_response,
          "/",
          n_total,
          ")"
        )
      )
    )

  ggplot2::ggplot(
    data = plot_data,
    mapping = ggplot2::aes(
      x = pct_response,
      y = label
    )
  ) +
    ggplot2::geom_col(
      fill = status_colours(statuses = response_label())[[1]],
      width = 0.6
    ) +
    ggplot2::geom_text(
      mapping = ggplot2::aes(label = bar_label),
      hjust = -0.1,
      size = 2.6,
      colour = report_palette()$ink,
      family = "Roboto"
    ) +
    ggplot2::facet_wrap(
      facets = ggplot2::vars(stage),
      ncol = 2
    ) +
    ggplot2::scale_x_continuous(
      labels = scales::label_percent(),
      breaks = c(0, 0.5, 1),
      limits = c(0, 1.6),
      expand = ggplot2::expansion(mult = c(0, 0))
    ) +
    ggplot2::labs(
      x = "Clients with a valid response",
      y = NULL
    ) +
    theme_report()
}


#' Plot the response statuses of one element
#'
#' @description The detail chart: one 100% stacked bar per collection
#'   stage, splitting the clients the element is required for into a valid
#'   response, each non-response category, and missing data records. The
#'   number of required clients is shown on each bar's axis label.
#'
#' @param responses (Data frame) Output of [build_responses()], usually
#'   filtered to one grantee.
#' @param registry (Data frame) Output of [create_element_registry()].
#' @param element (String) Element ID.
#'
#' @return (ggplot) Stacked horizontal bars, or a placeholder when nobody
#'   is in the element's universe.
plot_element_responses <- function(responses, registry, element) {
  element_id <- element
  counts <- count_element_statuses(
    responses = responses,
    element = element_id
  )

  if (nrow(counts) == 0) {
    return(plot_placeholder(message = "No records in this period"))
  }

  colours <- status_colours(statuses = counts$response_status)

  plot_data <- counts |>
    dplyr::mutate(
      response_status = factor(response_status, levels = names(colours)),
      stage_label = factor(
        paste0(
          dplyr::if_else(stage == "entry", "Project start", "Project exit"),
          " (N = ",
          n_total,
          ")"
        )
      )
    )
  stage_levels <- plot_data |>
    dplyr::distinct(stage, stage_label) |>
    dplyr::arrange(dplyr::desc(stage)) |>
    dplyr::pull(stage_label) |>
    as.character()
  plot_data$stage_label <- factor(plot_data$stage_label, levels = stage_levels)

  ggplot2::ggplot(
    data = plot_data,
    mapping = ggplot2::aes(
      x = pct,
      y = stage_label,
      fill = response_status
    )
  ) +
    ggplot2::geom_col(
      position = ggplot2::position_stack(reverse = TRUE),
      colour = "white",
      linewidth = 0.5,
      width = 0.6
    ) +
    ggplot2::scale_fill_manual(
      values = colours,
      drop = FALSE
    ) +
    ggplot2::scale_x_continuous(
      labels = scales::label_percent(),
      expand = ggplot2::expansion(mult = c(0, 0.02))
    ) +
    ggplot2::guides(fill = ggplot2::guide_legend(nrow = 2)) +
    ggplot2::labs(
      x = "Share of required clients",
      y = NULL
    ) +
    theme_report()
}


#' Count response statuses of one element per stage
#'
#' @inheritParams plot_element_responses
#'
#' @return (Data frame) `stage`, `response_status`, `n`, `n_total`, and
#'   `pct`.
#' @noRd
count_element_statuses <- function(responses, element) {
  element_id <- element

  responses |>
    dplyr::filter(element == element_id) |>
    dplyr::count(stage, response_status) |>
    dplyr::mutate(
      n_total = sum(n),
      pct = n / n_total,
      .by = stage
    )
}
