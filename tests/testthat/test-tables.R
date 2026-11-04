fixture_table_inputs <- function() {
  dm <- make_fixture_dm()
  population <- build_population(
    dm = dm,
    period = make_fixture_period()
  )
  sources <- build_sources(
    dm = dm,
    population = population
  )
  registry <- create_element_registry()
  check_inputs <- build_check_inputs(
    dm = dm,
    population = population,
    sources = sources,
    period = make_fixture_period()
  )
  list(
    registry = registry,
    responses = build_responses(
      registry = registry,
      sources = sources,
      population = population
    ),
    check_inputs = check_inputs,
    checks = run_checks(
      report_data = list(
        population = population,
        check_inputs = check_inputs
      )
    )
  )
}

table_data <- function(gt_table) {
  gt_table[["_data"]]
}

test_that("table_checks puts failures first", {
  table <- table_checks(checks = fixture_table_inputs()$checks)

  expect_s3_class(table, "gt_tbl")
  expect_equal(table_data(table)$status[1], "Fail")
})

test_that("table_element_responses counts statuses", {
  inputs <- fixture_table_inputs()
  table <- table_element_responses(
    responses = inputs$responses,
    registry = inputs$registry,
    element = "physical_disability"
  )
  rows <- table_data(table)

  expect_equal(rows$n_entry[rows$response_status == "Missing data record"], 2)
  expect_equal(rows$n_entry[rows$response_status == "Total"], 4)
  expect_equal(rows$response_status[1], "Client provided a response")
  expect_true("n_exit" %in% names(rows))
})

test_that("table_element_responses drops exit columns for entry elements", {
  inputs <- fixture_table_inputs()
  rows <- table_data(
    table_element_responses(
      responses = inputs$responses,
      registry = inputs$registry,
      element = "veteran_status"
    )
  )

  expect_false("n_exit" %in% names(rows))
})

test_that("table_element_responses handles zero rows", {
  inputs <- fixture_table_inputs()
  table <- table_element_responses(
    responses = inputs$responses[0, ],
    registry = inputs$registry,
    element = "physical_disability"
  )

  expect_equal(nrow(table_data(table)), 1)
})

test_that("table_ssn_crosstab counts", {
  rows <- table_data(
    table_ssn_crosstab(check_inputs = fixture_table_inputs()$check_inputs)
  )

  expect_equal(
    rows$`No Digits`[rows$ssn_data_quality == "Full SSN reported"],
    1
  )
})

test_that("table_labor_crosstab counts", {
  rows <- table_data(
    table_labor_crosstab(check_inputs = fixture_table_inputs()$check_inputs)
  )

  expect_equal(rows$Yes[rows$work_place_violence_threats == "No"], 1)
})

test_that("table_services summarises", {
  rows <- table_data(
    table_services(check_inputs = fixture_table_inputs()$check_inputs)
  )

  expect_equal(rows$n_without_service, c(1, 1))
  expect_equal(rows$total, c(2, 1))
})
