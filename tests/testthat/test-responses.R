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

test_that("build_responses counts a missing record as Data not collected", {
  statuses <- element_statuses(
    fixture_responses(),
    "income_from_any_source",
    "entry"
  )

  expect_equal(
    statuses,
    c(E1 = "Client provided an answer", E3 = "Data not collected")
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
      E1 = "Client provided an answer",
      E2 = "Client provided an answer",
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
      E1 = "Client provided an answer",
      E2 = "Client doesn't know",
      E3 = "Data not collected",
      E5 = "Data not collected"
    )
  )
})

test_that("build_responses sets is_response and project_id", {
  responses <- fixture_responses()

  expect_equal(
    responses$is_response,
    responses$response_status == "Client provided an answer"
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
      "response_value",
      "is_response"
    )
  )
})

test_that("build_responses keeps the answer given in response_value", {
  responses <- fixture_responses()
  rows <- dplyr::filter(
    responses,
    element == "date_of_birth"
  )

  expect_equal(
    rows$response_value[!rows$is_response],
    rows$response_status[!rows$is_response]
  )
  expect_false(any(rows$response_value == response_label()))
  expect_true(all(rows$response_value[rows$is_response] %in% c("6-13", "14-17", "25+")))
})

test_that("describe_missing_responses gives N and percent per stage", {
  responses <- fixture_responses()

  expect_equal(
    describe_missing_responses(
      responses = responses,
      element = "physical_disability"
    ),
    "At project start, 3 of the 4 clients required to answer (75.0%) did not provide a response; at project exit, 1 of the 1 (100.0%)."
  )
  expect_equal(
    describe_missing_responses(
      responses = responses,
      element = "veteran_status"
    ),
    "At project start, 0 of the 1 client required to answer (0.0%) did not provide a response."
  )
  expect_equal(
    describe_missing_responses(
      responses = responses[0, ],
      element = "veteran_status"
    ),
    ""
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
    c(E4 = "Client provided an answer")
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
  expect_equal(
    counts$n_entries_exited + counts$n_exits_entered_before,
    counts$n_exits
  )
})

test_that("describe_population gives totals, entries, and exit sources", {
  period <- list(start = "2026-07-01", end = "2026-09-30")
  counts <- tibble::tibble(
    n_entries = 24L,
    n_households = 24L,
    n_adults_entry = 3L,
    n_hoh_and_or_adult_entry = 24L,
    n_entries_exited = 20L,
    n_exits_entered_before = 3L,
    n_exits = 23L,
    n_hoh_and_or_adult_exit = 22L
  )
  describe_both <- function(counts) {
    paste(
      describe_population(counts = counts, period = period, part = "entries"),
      describe_population(counts = counts, period = period, part = "exits"),
      sep = "\n\n"
    )
  }
  expect_length(
    strsplit(describe_population(counts = counts, period = period), "\n\n")[[1]],
    2
  )
  expect_match(
    describe_population(counts = counts, period = period, part = "exits"),
    "^Of the 24 enrollments"
  )
  expect_match(
    describe_population(counts = counts, period = period, part = "entries"),
    "collected for them\\. @tbl-checks-integrity shows data quality checks on enrollments\\.$"
  )
  expect_match(
    describe_population(counts = counts, period = period, part = "exits"),
    "not part of this report\\. @tbl-checks-exits shows data quality checks on exits\\.$"
  )
  text <- describe_both(counts)
  paragraphs <- strsplit(text, "\n\n")[[1]]

  expect_length(paragraphs, 3)
  expect_match(paragraphs[1], "there were \\*\\*24 enrollments\\*\\* and \\*\\*23 exits\\*\\*\\.$")
  expect_match(paragraphs[2], "^The 24 enrollments were from \\*\\*24 distinct households\\*\\*")
  expect_match(paragraphs[2], "These groups are counted because some data elements are only collected for them\\.")
  expect_no_match(text, "\\^\\[", fixed = FALSE)
  expect_match(paragraphs[3], "^Of the 24 enrollments, \\*\\*20\\*\\* also exited during the period\\.")
  expect_match(paragraphs[3], "The other \\*\\*3\\*\\* exits were from enrollments that started before the period, for a total of \\*\\*23 exits\\*\\*\\.")
  expect_match(paragraphs[3], "accounted for \\*\\*22\\*\\* of the exits")

  counts$n_entries <- 1L
  counts$n_households <- 1L
  counts$n_exits_entered_before <- 1L
  text <- describe_both(counts)
  expect_match(text, "there was \\*\\*1 enrollment\\*\\*")
  expect_match(text, "The 1 enrollment was from \\*\\*1 distinct household\\*\\*")
  expect_match(text, "Of the 1 enrollment, ")
  expect_match(text, "The other \\*\\*1\\*\\* exit was from")

  counts$n_exits_entered_before <- 0L
  expect_match(
    describe_both(counts),
    "no exit was from an enrollment that started before the period"
  )

  counts$n_entries <- 0L
  counts$n_exits <- 3L
  expect_match(
    describe_both(counts),
    "All \\*\\*3 exits\\*\\* were from enrollments that started before"
  )

  counts$n_entries <- 1L
  counts$n_exits <- 0L
  text <- describe_both(counts)
  expect_length(strsplit(text, "\n\n")[[1]], 3)
  expect_no_match(text, "accounted for")
})
