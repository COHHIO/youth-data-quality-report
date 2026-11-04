fixture_report_data <- function(dm = make_fixture_dm()) {
  population <- build_population(
    dm = dm,
    period = make_fixture_period()
  )
  list(
    population = population,
    check_inputs = build_check_inputs(
      dm = dm,
      population = population,
      sources = build_sources(
        dm = dm,
        population = population
      ),
      period = make_fixture_period()
    )
  )
}

affected <- function(checks, check_pattern) {
  rows <- dplyr::filter(
    checks,
    stringr::str_detect(check, stringr::fixed(check_pattern))
  )
  rows$n_affected
}

test_that("new_check sets status and message", {
  passing <- new_check(
    area = "Integrity",
    check = "Example",
    n_affected = 0,
    n_total = 10,
    pass_message = "All good.",
    fail_message = "{n_affected} of {n_total} records are bad."
  )
  failing <- new_check(
    area = "Integrity",
    check = "Example",
    n_affected = 3,
    n_total = 10,
    pass_message = "All good.",
    fail_message = "{n_affected} of {n_total} record{?s} {?is/are} bad."
  )

  expect_equal(passing$status, "pass")
  expect_equal(passing$message, "All good.")
  expect_equal(failing$status, "fail")
  expect_equal(failing$message, "3 of 10 records are bad.")
  expect_true(is.na(failing$element))
  expect_setequal(
    names(failing),
    c("area", "element", "check", "n_affected", "n_total", "status", "message")
  )
})

test_that("check_duplicate_enrollments counts repeated ids", {
  checks <- check_duplicate_enrollments(report_data = fixture_report_data())

  expect_equal(checks$n_affected, 0)
  expect_equal(checks$n_total, 4)
})

test_that("check_household_heads finds households without a head", {
  checks <- check_household_heads(report_data = fixture_report_data())

  expect_equal(affected(checks, "no head of household"), 1)
  expect_equal(affected(checks, "more than one head of household"), 0)
})

test_that("check_ssn_consistency finds mismatches", {
  checks <- check_ssn_consistency(report_data = fixture_report_data())

  expect_equal(checks$n_affected, 1)
  expect_equal(checks$area, "SSN")
})

test_that("check_ethnicity_consistency finds mixed selections", {
  checks <- check_ethnicity_consistency(report_data = fixture_report_data())

  expect_equal(checks$n_affected, 1)
})

test_that("check_any_source_consistency checks every area and stage", {
  checks <- check_any_source_consistency(report_data = fixture_report_data())
  entry_value <- function(area_value, pattern) {
    checks |>
      dplyr::filter(
        area == area_value,
        stringr::str_detect(check, "entry"),
        stringr::str_detect(check, stringr::fixed(pattern))
      ) |>
      dplyr::pull(n_affected)
  }

  expect_equal(nrow(checks), 16)
  expect_equal(entry_value("Income", "Yes but no source selected"), 1)
  expect_equal(entry_value("Income", "Yes but no total monthly income"), 1)
  expect_equal(entry_value("Benefits", "No but a source selected"), 1)
  expect_equal(
    sum(checks$n_affected[checks$area == "Health Insurance"]),
    0
  )
})

test_that("check_services_provided counts per stage", {
  checks <- check_services_provided(report_data = fixture_report_data())

  expect_equal(affected(checks, "entry"), 1)
  expect_equal(checks$n_total[stringr::str_detect(checks$check, "entry")], 2)
  expect_equal(affected(checks, "exit"), 1)
})

test_that("check_duplicate_records reports one row per source", {
  checks <- check_duplicate_records(report_data = fixture_report_data())

  expect_equal(checks$n_affected[checks$element == "income"], 1)
  expect_equal(sum(checks$n_affected), 1)
})

test_that("check_missing_records counts enrollments without a record", {
  checks <- check_missing_records(report_data = fixture_report_data())
  income_entry <- dplyr::filter(
    checks,
    element == "income",
    stringr::str_detect(check, "^Enrollments")
  )

  expect_equal(income_entry$n_affected, 3)
  expect_equal(income_entry$n_total, 4)
  expect_equal(unique(checks$area), "Record match")
})

test_that("check_orphan_records reports orphans for all grantees only", {
  report_data <- fixture_report_data()
  checks <- check_orphan_records(report_data = report_data)

  expect_equal(affected(checks, "Exits"), 1)
  expect_equal(affected(checks, "Data records"), 1)

  report_data$check_inputs$orphan_records <- NULL
  expect_equal(nrow(check_orphan_records(report_data = report_data)), 0)
})

test_that("check_age_range and check_hoh_age flag implausible ages", {
  expect_equal(
    check_age_range(report_data = fixture_report_data())$n_affected,
    0
  )
  expect_equal(
    check_hoh_age(report_data = fixture_report_data())$n_affected,
    0
  )

  dm <- make_fixture_dm()
  dm$client$dob[dm$client$personal_id == "P3"] <- as.Date("2015-01-01")
  expect_equal(
    check_hoh_age(report_data = fixture_report_data(dm = dm))$n_affected,
    1
  )
})

test_that("run_checks binds every check in area order", {
  checks <- run_checks(report_data = fixture_report_data())

  expect_equal(checks$area[1], "Integrity")
  expect_true(
    all(
      c("Record match", "SSN", "Income", "Services") %in% checks$area
    )
  )
  expect_false(is.unsorted(match(checks$area, check_areas())))
})

test_that("show_checks formats lines", {
  checks <- dplyr::bind_rows(
    new_check(
      area = "Services",
      check = "a",
      n_affected = 0,
      n_total = 1,
      pass_message = "Fine.",
      fail_message = "Bad."
    ),
    new_check(
      area = "Services",
      check = "b",
      n_affected = 1,
      n_total = 1,
      pass_message = "Fine.",
      fail_message = "Bad."
    ),
    new_check(
      area = "Income",
      check = "c",
      n_affected = 1,
      n_total = 1,
      pass_message = "Fine.",
      fail_message = "Other.",
      element = "income"
    )
  )

  expect_equal(
    show_checks(checks = checks, area = "Services"),
    "✅ Fine.  \n❌ Bad."
  )
  expect_equal(
    show_checks(checks = checks, area = "Income", element = "income"),
    "❌ Other."
  )
})

test_that("IDs are only compared within an organization", {
  dm <- make_fixture_dm()
  # Reuse E1's enrollment ID and H1's household ID in another organization
  dm$enrollment$enrollment_id[dm$enrollment$enrollment_id == "E3"] <- "E1"
  dm$enrollment$household_id[dm$enrollment$household_id == "H2"] <- "H1"
  dm$domestic_violence$enrollment_id[
    dm$domestic_violence$enrollment_id == "E3"
  ] <- "E1"
  report_data <- fixture_report_data(dm = dm)

  expect_equal(
    check_duplicate_enrollments(report_data = report_data)$n_affected,
    0
  )
  heads <- check_household_heads(report_data = report_data)
  expect_equal(affected(heads, "more than one head of household"), 0)
})

test_that("messages agree with the affected count", {
  checks <- check_services_provided(report_data = fixture_report_data())

  expect_equal(
    checks$message[1],
    "1 of 2 heads of household and/or adults in enrollments was not provided any service."
  )
  missing <- check_missing_records(report_data = fixture_report_data())
  income_entry <- missing$message[
    missing$element == "income" & grepl("enrollments", missing$message)
  ]
  expect_equal(
    income_entry,
    "3 of 4 enrollments are missing an income (IncomeBenefits.csv) record."
  )
})
