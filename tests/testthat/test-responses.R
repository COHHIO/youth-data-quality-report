fixture_responses_inputs <- function() {
  dm <- make_fixture_dm()
  population <- build_population(
    dm = dm,
    period = make_fixture_period()
  )
  list(
    registry = create_element_registry(),
    sources = build_sources(
      dm = dm,
      population = population
    ),
    population = population
  )
}

fixture_responses <- function() {
  inputs <- fixture_responses_inputs()
  build_responses(
    registry = inputs$registry,
    sources = inputs$sources,
    population = inputs$population
  )
}

element_statuses <- function(responses, element_id, stage_value) {
  rows <- responses |>
    dplyr::filter(
      element == element_id,
      stage == stage_value
    ) |>
    dplyr::arrange(enrollment_id)
  purrr::set_names(rows$response_status, rows$enrollment_id)
}

test_that("build_responses marks missing data records", {
  statuses <- element_statuses(
    fixture_responses(),
    "income_from_any_source",
    "entry"
  )

  expect_equal(
    statuses,
    c(E1 = "Client provided a response", E3 = "Missing data record")
  )
})

test_that("build_responses applies the universe", {
  statuses <- element_statuses(fixture_responses(), "veteran_status", "entry")

  expect_equal(names(statuses), "E1")
})

test_that("build_responses applies non-response overrides", {
  statuses <- element_statuses(fixture_responses(), "ssn", "entry")

  expect_equal(
    statuses,
    c(
      E1 = "Client provided a response",
      E2 = "Client provided a response",
      E3 = "Approximate or partial SSN reported",
      E5 = "Data not collected"
    )
  )
})

test_that("build_responses applies gates", {
  responses <- fixture_responses()

  expect_equal(
    element_statuses(responses, "when_occurred", "entry"),
    c(E1 = "Client prefers not to answer")
  )
  expect_equal(
    element_statuses(responses, "coerced_to_continue_work", "exit"),
    c(E4 = "Data not collected")
  )
})

test_that("build_responses handles absent sources", {
  statuses <- element_statuses(
    fixture_responses(),
    "physical_disability",
    "entry"
  )

  expect_equal(
    statuses,
    c(
      E1 = "Client provided a response",
      E2 = "Client doesn't know",
      E3 = "Missing data record",
      E5 = "Missing data record"
    )
  )
})

test_that("build_responses sets is_response and project_id", {
  responses <- fixture_responses()

  expect_equal(
    responses$is_response,
    responses$response_status == "Client provided a response"
  )
  expect_type(responses$project_id, "character")
  expect_setequal(
    names(responses),
    c(
      "enrollment_id",
      "personal_id",
      "organization_id",
      "project_id",
      "element",
      "stage",
      "response_status",
      "is_response"
    )
  )
})

test_that("build_responses coerces factor columns", {
  inputs <- fixture_responses_inputs()
  inputs$sources$enrollment_client$veteran_status <- factor(
    inputs$sources$enrollment_client$veteran_status,
    levels = c("Data not collected", "No", "Yes")
  )
  inputs$sources$exit$destination <- factor(
    inputs$sources$exit$destination,
    levels = c("Rental", "Other")
  )
  responses <- build_responses(
    registry = inputs$registry,
    sources = inputs$sources,
    population = inputs$population
  )

  expect_type(responses$response_status, "character")
  expect_equal(
    element_statuses(responses, "living_situation", "exit"),
    c(E4 = "Client provided a response")
  )
})

test_that("build_responses rejects unknown columns", {
  inputs <- fixture_responses_inputs()
  inputs$registry$column[inputs$registry$element == "veteran_status"] <- "nope"

  expect_snapshot(
    build_responses(
      registry = inputs$registry,
      sources = inputs$sources,
      population = inputs$population
    ),
    error = TRUE
  )
})

test_that("summarise_response_rates computes rates", {
  rates <- summarise_response_rates(
    responses = fixture_responses(),
    registry = create_element_registry()
  )
  income_entry <- dplyr::filter(
    rates,
    element == "income_from_any_source",
    stage == "entry"
  )

  expect_equal(income_entry$n_response, 1)
  expect_equal(income_entry$n_total, 2)
  expect_equal(income_entry$pct_response, 0.5)
  expect_false("when_occurred" %in% rates$element)
  expect_false(anyNA(rates$pct_response))
})

test_that("summarise_population counts", {
  counts <- summarise_population(
    population = fixture_responses_inputs()$population
  )

  expect_equal(counts$n_entries, 4)
  expect_equal(counts$n_households, 3)
  expect_equal(counts$n_adults_entry, 1)
  expect_equal(counts$n_hoh_and_or_adult_entry, 2)
  expect_equal(counts$n_exits, 1)
  expect_equal(counts$n_hoh_and_or_adult_exit, 1)
})
