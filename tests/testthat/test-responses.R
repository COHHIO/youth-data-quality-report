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

test_that("summarise_response_rates_by_grantee splits rates by grantee", {
  responses <- fixture_responses()
  registry <- create_element_registry()
  config <- make_fixture_config()
  rates <- summarise_response_rates_by_grantee(
    responses = responses,
    registry = registry,
    config = config
  )
  all_rates <- summarise_response_rates(
    responses = dplyr::filter(
      responses,
      as.character(project_id) %in% config$grantees[[1]]$project_ids
    ),
    registry = registry
  )

  expect_equal(
    unique(rates$grantee),
    c("All Grantees", "Grantee A", "Family & Community Services, Inc.")
  )
  expect_equal(
    dplyr::select(
      dplyr::filter(rates, grantee == "All Grantees"),
      -grantee
    ),
    all_rates
  )
  expect_equal(
    nrow(dplyr::filter(rates, grantee == "Grantee A")),
    nrow(all_rates)
  )
  expect_equal(
    sum(rates$n_total[rates$grantee != "All Grantees"]),
    sum(all_rates$n_total)
  )
})

record_completeness_inputs <- function() {
  registry <- tidyr::expand_grid(
    element = c("a", "b", "c"),
    stage = c("entry", "exit")
  ) |>
    dplyr::mutate(
      file = "X.csv",
      label = toupper(element),
      universe = "all_clients",
      gate_column = NA_character_
    )
  # Enrollment 1 answers all, 2 skips b, 3 has a record with no answers,
  # 4 has no record (both no answer provided); all at entry only
  answered <- tibble::tribble(
    ~enrollment_id , ~a    , ~b    , ~c    ,
    "1"            , TRUE  , TRUE  , TRUE  ,
    "2"            , TRUE  , FALSE , TRUE  ,
    "3"            , FALSE , FALSE , FALSE ,
    "4"            , FALSE , FALSE , FALSE
  )
  responses <- answered |>
    tidyr::pivot_longer(
      cols = c(a, b, c),
      names_to = "element",
      values_to = "is_response"
    ) |>
    dplyr::mutate(
      personal_id = enrollment_id,
      organization_id = "1",
      stage = "entry"
    )
  list(
    registry = registry,
    responses = responses
  )
}

test_that("count_record_completeness puts each enrollment in one category", {
  inputs <- record_completeness_inputs()
  counts <- count_record_completeness(
    responses = inputs$responses,
    registry = inputs$registry,
    file = "X.csv"
  )

  expect_equal(
    levels(counts$category),
    c(
      "All 3 answered",
      "2 of 3 answered",
      "1 of 3 answered",
      "None answered"
    )
  )
  entry <- dplyr::filter(counts, stage == "entry")
  expect_equal(entry$n, c(1L, 1L, 0L, 2L))
  expect_equal(entry$pct, c(0.25, 0.25, 0, 0.5))
  exit <- dplyr::filter(counts, stage == "exit")
  expect_equal(exit$n, rep(0L, 4))
  expect_true(all(is.na(exit$pct)))
})

test_that("count_record_completeness counts only the given elements", {
  inputs <- record_completeness_inputs()
  counts <- count_record_completeness(
    responses = inputs$responses,
    registry = inputs$registry,
    file = "X.csv",
    elements = c("a", "c")
  )

  expect_equal(
    levels(counts$category),
    c("All 2 answered", "1 of 2 answered", "None answered")
  )
  # Enrollment 2 answered a and c, so its skipped b no longer counts
  expect_equal(dplyr::filter(counts, stage == "entry")$n, c(2L, 0L, 2L))
  expect_equal(
    describe_one_unanswered(
      responses = inputs$responses,
      registry = inputs$registry,
      file = "X.csv",
      elements = c("a", "c")
    ),
    ""
  )
})

test_that("health_status_elements are HealthAndDV.csv elements with one universe", {
  registry <- create_element_registry()
  health <- dplyr::filter(registry, element %in% health_status_elements())

  expect_setequal(unique(health$element), health_status_elements())
  expect_true(all(health$file == "HealthAndDV.csv"))
  expect_true(all(is.na(health$gate_column)))
  expect_equal(dplyr::n_distinct(health$universe), 1)
})

test_that("count_record_completeness rejects questions with different universes", {
  inputs <- record_completeness_inputs()
  inputs$registry$universe[[1]] <- "adults"

  expect_error(
    count_record_completeness(
      responses = inputs$responses,
      registry = inputs$registry,
      file = "X.csv"
    ),
    class = "rlang_error"
  )
})

test_that("count_record_completeness returns NULL when nobody is required", {
  inputs <- record_completeness_inputs()

  expect_null(
    count_record_completeness(
      responses = inputs$responses[0, ],
      registry = inputs$registry,
      file = "X.csv"
    )
  )
})

test_that("describe_one_unanswered names the question left out", {
  inputs <- record_completeness_inputs()

  expect_equal(
    describe_one_unanswered(
      responses = inputs$responses,
      registry = inputs$registry,
      file = "X.csv"
    ),
    "Of the 1 project start record with one question unanswered, 1 left out B."
  )
  expect_equal(
    describe_one_unanswered(
      responses = dplyr::filter(inputs$responses, enrollment_id != "2"),
      registry = inputs$registry,
      file = "X.csv"
    ),
    ""
  )
})
