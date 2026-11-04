fixture_plot_inputs <- function() {
  dm <- make_fixture_dm()
  population <- build_population(
    dm = dm,
    period = make_fixture_period()
  )
  registry <- create_element_registry()
  list(
    registry = registry,
    responses = build_responses(
      registry = registry,
      sources = build_sources(
        dm = dm,
        population = population
      ),
      population = population
    )
  )
}

test_that("status_colours maps fixed statuses", {
  colours <- status_colours(
    statuses = c(
      "Missing data record",
      "Client provided a response",
      "Data not collected",
      "Worker does not know"
    )
  )

  expect_equal(colours[["Client provided a response"]], "#2F70C8")
  expect_equal(colours[["Missing data record"]], "#9E9E9E")
  expect_equal(colours[["Data not collected"]], "#A3252A")
  expect_equal(colours[["Worker does not know"]], "#B84A9E")
  expect_equal(
    names(colours),
    c(
      "Client provided a response",
      "Worker does not know",
      "Data not collected",
      "Missing data record"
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

test_that("plot_element_responses stacks statuses", {
  inputs <- fixture_plot_inputs()
  plot <- plot_element_responses(
    responses = inputs$responses,
    registry = inputs$registry,
    element = "physical_disability"
  )
  bars <- ggplot2::layer_data(plot, i = 1)

  expect_s3_class(plot, "ggplot")
  expect_equal(dplyr::n_distinct(bars$fill[bars$y == 2]), 3)
})

test_that("plot_element_responses handles zero rows", {
  inputs <- fixture_plot_inputs()
  plot <- plot_element_responses(
    responses = inputs$responses[0, ],
    registry = inputs$registry,
    element = "physical_disability"
  )
  layer <- ggplot2::layer_data(plot, i = 1)

  expect_equal(length(plot$layers), 1)
  expect_equal(layer$label, "No records in this period")
})
