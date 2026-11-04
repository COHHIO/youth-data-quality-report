fixture_check_inputs <- function(dm = make_fixture_dm()) {
  population <- build_population(
    dm = dm,
    period = make_fixture_period()
  )
  build_check_inputs(
    dm = dm,
    population = population,
    sources = build_sources(
      dm = dm,
      population = population
    ),
    period = make_fixture_period()
  )
}

test_that("any_source flags income", {
  income_e1 <- fixture_check_inputs()$any_source |>
    dplyr::filter(
      area == "Income",
      stage == "entry",
      enrollment_id == "E1"
    )

  expect_equal(income_e1$any_source, "Yes")
  expect_equal(income_e1$selected_one_or_more_sources, "No")
  expect_equal(income_e1$has_total_monthly_income, "No")
})

test_that("any_source flags benefits", {
  benefits_e1 <- fixture_check_inputs()$any_source |>
    dplyr::filter(
      area == "Benefits",
      stage == "entry",
      enrollment_id == "E1"
    )

  expect_equal(benefits_e1$any_source, "No")
  expect_equal(benefits_e1$selected_one_or_more_sources, "Yes")
  expect_true(is.na(benefits_e1$has_total_monthly_income))
})

test_that("any_source covers all clients for insurance", {
  insurance <- fixture_check_inputs()$any_source |>
    dplyr::filter(
      area == "Health Insurance",
      stage == "entry"
    )

  expect_setequal(insurance$enrollment_id, c("E1", "E2"))
})

test_that("services flags enrollments", {
  services <- fixture_check_inputs()$services
  flag <- function(stage_value, id) {
    services$has_service[
      services$stage == stage_value & services$enrollment_id == id
    ]
  }

  expect_equal(flag("entry", "E1"), "Yes")
  expect_equal(flag("entry", "E3"), "No")
  expect_equal(flag("exit", "E4"), "No")
  expect_equal(nrow(services), 3)
})

test_that("duplicates are listed with their project", {
  duplicates <- fixture_check_inputs()$duplicates

  expect_equal(nrow(duplicates), 1)
  expect_equal(duplicates$source, "income")
  expect_equal(duplicates$stage, "entry")
  expect_equal(duplicates$enrollment_id, "E1")
  expect_equal(duplicates$project_id, "1")
})

test_that("orphan records are found", {
  orphans <- fixture_check_inputs()$orphan_records |>
    dplyr::arrange(source)

  expect_equal(
    paste(orphans$source, orphans$enrollment_id, sep = "/"),
    c("exit/E9", "income/E8")
  )
})

test_that("record_match flags missing records", {
  income_entry <- fixture_check_inputs()$record_match |>
    dplyr::filter(
      source == "income",
      stage == "entry"
    )

  expect_equal(nrow(income_entry), 4)
  expect_setequal(
    income_entry$enrollment_id[!income_entry$has_record],
    c("E2", "E3", "E5")
  )
  expect_false(
    any(
      fixture_check_inputs()$record_match$source == "domestic_violence" &
        fixture_check_inputs()$record_match$stage == "exit"
    )
  )
})

test_that("labor holds exits", {
  labor <- fixture_check_inputs()$labor

  expect_equal(labor$enrollment_id, "E4")
  expect_equal(labor$workplace_promise_difference, "Yes")
})

test_that("enrollment_client and ethnicity carry project ids", {
  inputs <- fixture_check_inputs()

  expect_setequal(
    inputs$enrollment_client$enrollment_id,
    c("E1", "E2", "E3", "E5")
  )
  expect_true(all(
    c("project_id", "ssn_length", "household_id") %in%
      names(inputs$enrollment_client)
  ))
  expect_true("project_id" %in% names(inputs$ethnicity))
})
