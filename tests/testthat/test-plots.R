fixture_plot_inputs <- function() {
  dm <- make_fixture_dm()
  population <- build_population(
    dm = dm,
    period = make_fixture_period()
  )
  sources <- build_sources(
    dm = dm,
    population = population
  )
  registry <- create_element_registry() |>
    add_response_values(sources = sources)
  list(
    registry = registry,
    responses = build_responses(
      registry = registry,
      sources = sources,
      population = population
    )
  )
}

test_that("status_colours maps fixed statuses", {
  colours <- status_colours(
    statuses = c(
      "Client provided an answer",
      "Data not collected",
      "Worker does not know"
    )
  )

  expect_equal(colours[["Client provided an answer"]], "#2F70C8")
  expect_equal(colours[["Data not collected"]], "#A3252A")
  expect_equal(colours[["Worker does not know"]], "#B84A9E")
  expect_equal(
    names(colours),
    c(
      "Client provided an answer",
      "Worker does not know",
      "Data not collected"
    )
  )
})

test_that("plot_response_rates returns a ggplot", {
  inputs <- fixture_plot_inputs()
  rates <- summarise_response_rates(
    responses = inputs$responses,
    registry = inputs$registry
  )
  plot <- plot_response_rates(rates = rates)

  expect_s3_class(plot, "ggplot")
  expect_equal(nrow(ggplot2::layer_data(plot, i = 1)), nrow(rates))
})

test_that("plot_response_rates greys out stages an element is not collected at", {
  inputs <- fixture_plot_inputs()
  rates <- summarise_response_rates(
    responses = inputs$responses,
    registry = inputs$registry
  )
  plot <- plot_response_rates(rates = rates)
  n_rows <- nrow(dplyr::distinct(rates, file, label))
  not_collected <- ggplot2::layer_data(plot, i = 5)

  expect_gt(nrow(not_collected), 0)
  expect_equal(nrow(not_collected), 2 * n_rows - nrow(rates))
  expect_true(all(not_collected$label == "Not collected"))
})

test_that("describe_age_range gives the youngest and oldest whole-year age", {
  expect_equal(
    describe_age_range(
      check_inputs = list(
        enrollment_client = tibble::tibble(age = c(16.5, NA, 17.2, 24.9))
      )
    ),
    "Clients reported ages ranging from 16 to 24 years."
  )
  expect_equal(
    describe_age_range(
      check_inputs = list(enrollment_client = tibble::tibble(age = 18.3))
    ),
    "All clients reported an age of 18 years."
  )
  expect_equal(
    describe_age_range(
      check_inputs = list(enrollment_client = tibble::tibble(age = NA_real_))
    ),
    "No client has a date of birth in this period."
  )
})

test_that("plot_element_responses draws a bar per value and stage", {
  inputs <- fixture_plot_inputs()
  plot <- plot_element_responses(
    responses = inputs$responses,
    registry = inputs$registry,
    element = "physical_disability"
  )
  bars <- plot$data

  expect_s3_class(plot, "ggplot")
  # Yes and three non-responses, at both stages, zeros included
  expect_equal(nrow(bars), 8)
  expect_equal(sum(bars$n == 0), 4)
  expect_equal(
    levels(bars$response_value)[1],
    "Data not collected"
  )
  expect_equal(
    unique(bars$fill_status[bars$is_response]),
    response_label()
  )
  expect_equal(
    levels(bars$stage),
    c("Project start (N = 4)", "Project exit (N = 1)")
  )
})

test_that("plot_ethnicity_categories draws a bar per category, most common at the top", {
  selections <- tibble::tibble(
    ethnicity = factor(
      c("White", "Asian", "White"),
      levels = c("Asian", "Black", "White")
    )
  )
  plot <- plot_ethnicity_categories(
    responses = tibble::tibble(
      element = "race_and_ethnicity",
      stage = "entry",
      enrollment_id = c("E1", "E2", "E3", "E4")
    ),
    check_inputs = list(ethnicity_selections = selections)
  )

  expect_s3_class(plot, "ggplot")
  expect_equal(nrow(plot$data), 3)
  # ggplot draws the first level at the bottom
  expect_equal(levels(plot$data$ethnicity), c("Black", "Asian", "White"))
  expect_equal(plot$labels$x, "Share of clients required to answer (N = 4)")
})

test_that("plot_ethnicity_categories handles nobody asked", {
  plot <- plot_ethnicity_categories(
    responses = tibble::tibble(
      element = character(),
      stage = character()
    ),
    check_inputs = list(ethnicity_selections = tibble::tibble())
  )

  expect_s3_class(plot, "ggplot")
})

test_that("plot_element_responses handles an element nobody was asked", {
  inputs <- fixture_plot_inputs()
  plot <- plot_element_responses(
    responses = inputs$responses[0, ],
    registry = inputs$registry,
    element = "physical_disability"
  )

  expect_s3_class(plot, "ggplot")
  expect_equal(
    element_figure_height(
      responses = inputs$responses[0, ],
      registry = inputs$registry,
      element = "physical_disability"
    ),
    0.8
  )
})

test_that("element_figure_height grows with the number of bars", {
  inputs <- fixture_plot_inputs()
  height <- function(element) {
    element_figure_height(
      responses = inputs$responses,
      registry = inputs$registry,
      element = element
    )
  }

  expect_gt(height("physical_disability"), height("veteran_status"))
})

test_that("chart_values drops zero answers only from long lists", {
  long <- tibble::tibble(
    stage = rep(c("entry", "exit"), times = c(3, max_values_with_zeros() + 2)),
    response_value = c(
      "A", "B", "Data not collected",
      paste0("V", seq_len(max_values_with_zeros() + 1)), "Data not collected"
    ),
    is_response = c(TRUE, TRUE, FALSE, rep(TRUE, max_values_with_zeros() + 1), FALSE),
    n = c(1L, 0L, 0L, 1L, rep(0L, max_values_with_zeros()), 0L)
  )
  kept <- chart_values(long = long)

  expect_equal(kept$response_value[kept$stage == "entry"], c("A", "B", "Data not collected"))
  expect_equal(kept$response_value[kept$stage == "exit"], c("V1", "Data not collected"))
})

test_that("plot_element_responses can draw one stage", {
  inputs <- fixture_plot_inputs()
  plot <- plot_element_responses(
    responses = inputs$responses,
    registry = inputs$registry,
    element = "living_situation",
    stage = "exit"
  )

  expect_equal(levels(plot$data$stage), "Project exit (N = 1)")
  expect_equal(
    caption_element(
      registry = inputs$registry,
      element = "living_situation",
      type = "chart",
      stage = "exit"
    ),
    "Share of Clients by Living Situation Response at Project Exit"
  )
})

test_that("plot_length_of_stay draws every bin, zeros included", {
  stays <- tibble::tibble(
    days = c(0, 3),
    bin = factor(c("Same day", "1 day to 1 week"), levels = length_of_stay_bins()),
    entered_in_period = TRUE
  )
  plot <- plot_length_of_stay(length_of_stay = stays)

  expect_equal(nrow(plot$data), length(length_of_stay_bins()))
  expect_equal(levels(plot$data$bin)[length(length_of_stay_bins())], "Same day")
  expect_s3_class(plot_length_of_stay(length_of_stay = stays[0, ]), "ggplot")
})

test_that("diagram_population draws the period's entries and exits", {
  counts <- tibble::tibble(
    n_entries = 24L,
    n_entries_exited = 20L,
    n_exits_entered_before = 3L,
    n_exits = 23L,
    n_adults_entry = 10L,
    n_hoh_and_or_adult_entry = 1L,
    n_hoh_and_or_adult_exit = 0L
  )
  diagram <- diagram_population(counts = counts)

  expect_match(diagram, "^```\\{mermaid\\}\n%%\\| label: fig-population-flow")
  expect_match(diagram, "<b>24</b> enrollments<br/>started in the period")
  expect_match(diagram, "<b>4</b> enrollments<br/>not yet exited")
  expect_match(diagram, "<b>3</b> enrollments<br/>started before the period")
  expect_match(diagram, "<b>23</b> exits<br/>in the period\"")
  expect_match(diagram, "<b>10</b> adults<br/><b>1</b> head of household<br/>and/or adult")
  expect_no_match(diagram, "<b>0</b>")
  expect_match(diagram, "exited --> exits")
  expect_match(diagram, "before --> exits")

  counts$n_hoh_and_or_adult_exit <- 2L
  expect_match(
    diagram_population(counts = counts),
    "in the period<hr[^>]*/><span[^>]*><b>2</b> heads of household<br/>and/or adults</span>\""
  )

  counts$n_entries <- 0L
  counts$n_entries_exited <- 0L
  counts$n_exits <- 3L
  diagram <- diagram_population(counts = counts)
  expect_no_match(diagram, "entries|still_enrolled")
  expect_match(diagram, "class exits total")
  expect_match(diagram, "class before part")

  counts$n_exits_entered_before <- 0L
  counts$n_exits <- 0L
  expect_no_match(diagram_population(counts = counts), "class .* part")
})

test_that("plot_grantee_comparison draws one cell per grantee and row", {
  inputs <- fixture_plot_inputs()
  rates <- summarise_response_rates_by_grantee(
    responses = inputs$responses,
    registry = inputs$registry,
    config = make_fixture_config()
  )
  files <- c("Client.csv", "Enrollment.csv")
  plot <- plot_grantee_comparison(
    rates = rates,
    files = files
  )
  shown <- dplyr::filter(rates, file %in% files)
  cells <- ggplot2::layer_data(plot, i = 1)
  labels <- ggplot2::layer_data(plot, i = 2)$label

  expect_s3_class(plot, "ggplot")
  expect_equal(nrow(cells), nrow(shown))
  expect_true(all(shown$stage == "entry"))
  expect_equal(
    sum(labels == "–"),
    sum(shown$n_total == 0)
  )
})

test_that("plot_grantee_comparison labels rows with their stage", {
  expect_equal(
    grantee_comparison_row_label(row = "Client.csv|SSN|Start"),
    "SSN · Start"
  )
})

test_that("grantee_summary_chunks writes one labelled figure per grantee", {
  chunks <- grantee_summary_chunks(
    grantees = reported_grantees(config = make_fixture_config())
  )

  expect_length(chunks, 1)
  expect_match(chunks, "#| label: fig-response-rates-grantee-a", fixed = TRUE)
  expect_match(
    chunks,
    "#| label: fig-response-rates-family-community-services-inc",
    fixed = TRUE
  )
  expect_match(chunks, "### Family & Community Services, Inc.", fixed = TRUE)
  expect_match(chunks, 'grantee == "Grantee A"', fixed = TRUE)
})

test_that("plot_file_response_rates draws one bar per element and stage of the file", {
  inputs <- fixture_plot_inputs()
  rates <- summarise_response_rates(
    responses = inputs$responses,
    registry = inputs$registry
  )
  plot <- plot_file_response_rates(
    rates = rates,
    file = "Disabilities.csv"
  )
  shown <- dplyr::filter(rates, file == "Disabilities.csv")

  expect_s3_class(plot, "ggplot")
  expect_equal(nrow(ggplot2::layer_data(plot, i = 2)), nrow(shown))
  expect_equal(
    levels(plot$layers[[2]]$data$label),
    rev(unique(shown$label))
  )
})

test_that("plot_file_response_rates keeps only the given elements", {
  inputs <- fixture_plot_inputs()
  rates <- summarise_response_rates(
    responses = inputs$responses,
    registry = inputs$registry
  )
  plot <- plot_file_response_rates(
    rates = rates,
    file = "HealthAndDV.csv",
    elements = health_status_elements()
  )
  shown <- dplyr::filter(rates, element %in% health_status_elements())

  expect_equal(nrow(ggplot2::layer_data(plot, i = 2)), nrow(shown))
  expect_setequal(
    levels(plot$layers[[2]]$data$label),
    unique(shown$label)
  )
})

test_that("plot_file_response_rates returns a placeholder for an unknown file", {
  plot <- plot_file_response_rates(
    rates = summarise_response_rates(
      responses = fixture_plot_inputs()$responses,
      registry = fixture_plot_inputs()$registry
    ),
    file = "Nothing.csv"
  )

  expect_s3_class(plot, "ggplot")
})

test_that("plot_record_completeness draws a bar per category and stage, zeros included", {
  inputs <- fixture_plot_inputs()
  plot <- plot_record_completeness(
    responses = inputs$responses,
    registry = inputs$registry,
    file = "Disabilities.csv"
  )
  counts <- count_record_completeness(
    responses = inputs$responses,
    registry = inputs$registry,
    file = "Disabilities.csv"
  )

  expect_s3_class(plot, "ggplot")
  expect_equal(nrow(ggplot2::layer_data(plot, i = 1)), nrow(counts))
})
