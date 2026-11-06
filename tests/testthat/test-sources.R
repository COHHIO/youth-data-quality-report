fixture_sources <- function() {
  dm <- make_fixture_dm()
  population <- build_population(
    dm = dm,
    period = make_fixture_period()
  )
  build_sources(
    dm = dm,
    population = population
  )
}

test_that("prep_program_specific keeps the latest duplicate", {
  income <- prep_program_specific(data = make_fixture_dm()$income)
  e1_entry <- dplyr::filter(income, enrollment_id == "E1", stage == "entry")

  expect_equal(nrow(e1_entry), 1)
  expect_equal(as.Date(e1_entry$date_updated), as.Date("2026-07-06"))
})

test_that("prep_program_specific drops other stages", {
  income <- prep_program_specific(data = make_fixture_dm()$income)

  expect_true(all(income$stage %in% c("entry", "exit")))
  expect_equal(nrow(income), 3)
})

test_that("prep_disabilities fills absent types", {
  disabilities <- prep_disabilities(dm = make_fixture_dm())
  e1 <- dplyr::filter(disabilities, enrollment_id == "E1")

  expect_equal(e1$physical_disability, "Yes")
  expect_equal(e1$hiv_aids, "Data not collected")
  expect_false("E3" %in% disabilities$enrollment_id)
  expect_setequal(
    setdiff(names(disabilities), c(id_columns(), "stage")),
    c(
      "physical_disability",
      "developmental_disability",
      "chronic_health_condition",
      "hiv_aids",
      "mental_health_disorder",
      "substance_use_disorder"
    )
  )
})

test_that("prep_exit flags labor exploitation", {
  exit <- prep_exit(dm = make_fixture_dm())

  expect_equal(
    exit$experienced_labor_exploitation[exit$enrollment_id == "E4"],
    "Yes"
  )
  expect_equal(
    exit$experienced_labor_exploitation[exit$enrollment_id == "E1"],
    "No"
  )
  expect_true(all(exit$stage == "exit"))
})

test_that("prep_ethnicity collapses selections", {
  ethnicity <- fixture_sources()$ethnicity
  e2 <- dplyr::filter(ethnicity, enrollment_id == "E2")
  e3 <- dplyr::filter(ethnicity, enrollment_id == "E3")

  expect_equal(e2$n_ethnicities, 1)
  expect_equal(e2$n_missing, 1)
  expect_equal(
    e2$has_valid_selection,
    "Client identified with one or more races or ethnicities"
  )
  expect_equal(e3$has_valid_selection, "Data not collected")
})

test_that("prep_enrollment_client computes ssn length", {
  enrollment_client <- prep_enrollment_client(dm = make_fixture_dm())
  ssn_length <- purrr::set_names(
    enrollment_client$ssn_length,
    enrollment_client$enrollment_id
  )

  expect_equal(
    unname(ssn_length[c("E1", "E2", "E3")]),
    c("9 Digits", "No Digits", "1 to 8 Digits")
  )
  expect_equal(
    as.character(
      enrollment_client$age_grouped[enrollment_client$enrollment_id == "E5"]
    ),
    "Data not collected"
  )
  expect_equal(
    levels(enrollment_client$age_grouped),
    c("0-5", "6-13", "14-17", "18-24", "25+", "Data not collected")
  )
})

test_that("prep_enrollment_client keeps sex", {
  enrollment_client <- prep_enrollment_client(dm = make_fixture_dm())

  expect_equal(
    enrollment_client$sex[enrollment_client$enrollment_id == "E3"],
    "Client prefers not to answer"
  )
})

test_that("build_sources returns every source", {
  expect_setequal(
    names(fixture_sources()),
    c(
      "enrollment_client",
      "ethnicity",
      "disabilities",
      "exit",
      "income",
      "benefits",
      "education",
      "employment",
      "health",
      "domestic_violence"
    )
  )
})
