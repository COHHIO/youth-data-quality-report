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
      registry = create_element_registry(),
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

test_that("new_check sets status and stage", {
  passing <- new_check(
    area = "Integrity",
    check = "Example",
    n_affected = 0,
    n_total = 10
  )
  failing <- new_check(
    area = "Income",
    check = "Example",
    n_affected = 3,
    n_total = 10,
    element = "income",
    stage = "exit"
  )

  expect_equal(passing$status, "pass")
  expect_true(is.na(passing$stage))
  expect_true(is.na(passing$element))
  expect_equal(failing$status, "fail")
  expect_equal(failing$stage, "exit")
  expect_setequal(
    names(failing),
    c("area", "element", "stage", "check", "n_affected", "n_total", "status")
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
        stage == "entry",
        stringr::str_detect(check, stringr::fixed(pattern))
      ) |>
      dplyr::pull(n_affected)
  }

  expect_equal(nrow(checks), 16)
  expect_equal(dplyr::n_distinct(checks$check), 8)
  expect_false(any(stringr::str_detect(checks$check, "entry|exit")))
  expect_equal(entry_value("Income", '"Yes" but no source is selected'), 1)
  expect_equal(entry_value("Income", '"Yes" but no total monthly income'), 1)
  expect_equal(entry_value("Benefits", '"No" but a source is selected'), 1)
  expect_equal(
    sum(checks$n_affected[checks$area == "Health Insurance"]),
    0
  )
})

test_that("check_services_provided counts per stage", {
  checks <- check_services_provided(report_data = fixture_report_data())

  expect_equal(checks$stage, c("entry", "exit"))
  expect_equal(dplyr::n_distinct(checks$check), 1)
  expect_equal(checks$n_affected, c(1, 1))
  expect_equal(checks$n_total[checks$stage == "entry"], 2)
})

test_that("check_services_outside_enrollment counts per stage", {
  dm <- make_fixture_dm()
  dm$services <- dplyr::bind_rows(
    dm$services,
    tibble::tibble(
      enrollment_id = c("E3", "E4"),
      personal_id = c("P3", "P4"),
      organization_id = c(20L, 10L),
      date_provided = as.Date(c("2026-07-20", "2026-08-01")),
      type_provided = "Case management"
    )
  )
  checks <- check_services_outside_enrollment(
    report_data = fixture_report_data(dm = dm)
  )

  expect_equal(checks$area, c("Services", "Services"))
  expect_equal(checks$stage, c("entry", "exit"))
  expect_equal(dplyr::n_distinct(checks$check), 1)
  expect_equal(checks$n_affected, c(1, 1))
  expect_equal(checks$n_total, c(2, 1))
})

test_that("check_safe_exit_destination flags safe exits to homelessness", {
  checks <- check_safe_exit_destination(report_data = fixture_report_data())

  expect_equal(checks$area, rep("Safe and Appropriate Exit", 2))
  expect_equal(checks$stage, c("exit", "exit"))
  expect_equal(checks$n_affected, c(0, 0))
  expect_equal(checks$n_total, c(1, 1))

  dm <- make_fixture_dm()
  dm$exit$destination[dm$exit$enrollment_id == "E4"] <- "Safe Haven"
  dm$exit$destination_safe_worker[dm$exit$enrollment_id == "E4"] <- "No"
  checks <- check_safe_exit_destination(
    report_data = fixture_report_data(dm = dm)
  )
  expect_equal(affected(checks, "Client says"), 1)
  expect_equal(affected(checks, "Worker says"), 0)
})

test_that("check_pregnancy_sex flags pregnant clients recorded as male", {
  checks <- check_pregnancy_sex(report_data = fixture_report_data())

  expect_equal(checks$area, rep("Pregnancy Status", 2))
  expect_equal(checks$stage, c("entry", "exit"))
  expect_equal(checks$n_affected, c(0, 0))

  dm <- make_fixture_dm()
  dm$health$pregnancy_status <- "Yes"
  dm$client$sex[dm$client$personal_id == "P1"] <- "Male"
  checks <- check_pregnancy_sex(report_data = fixture_report_data(dm = dm))
  expect_equal(checks$n_affected, c(1, 0))
})

test_that("check_orphan_records reports orphans for all grantees only", {
  report_data <- fixture_report_data()
  checks <- check_orphan_records(report_data = report_data)

  expect_equal(affected(checks, "Exits"), 1)
  expect_equal(affected(checks, "data records"), 1)
  expect_equal(checks$area, c("Exits", "Orphan records"))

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

test_that("check_exit_dates finds exits before their entry", {
  checks <- check_exit_dates(report_data = fixture_report_data())

  expect_equal(checks$area, "Exits")
  expect_equal(checks$n_affected, 0)
  expect_equal(checks$n_total, 1)

  dm <- make_fixture_dm()
  dm$enrollment$entry_date[dm$enrollment$enrollment_id == "E4"] <- as.Date(
    "2026-08-01"
  )
  expect_equal(
    check_exit_dates(report_data = fixture_report_data(dm = dm))$n_affected,
    1
  )
})

test_that("run_checks binds every check in area order", {
  checks <- run_checks(report_data = fixture_report_data())

  expect_equal(checks$area[1], "Integrity")
  expect_true(
    all(
      c("Exits", "SSN", "Income", "Services") %in% checks$area
    )
  )
  expect_false(is.unsorted(match(checks$area, check_areas())))
  expect_true("Exits dated before the enrollment's entry date" %in% checks$check)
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

test_that("check_missing_records counts required clients with no record", {
  checks <- check_missing_records(report_data = fixture_report_data())
  income <- dplyr::filter(checks, element == "IncomeBenefits.csv")

  expect_equal(unique(checks$area), "Missing records")
  expect_equal(
    unique(checks$element),
    c(
      "Disabilities.csv",
      "EmploymentEducation.csv",
      "HealthAndDV.csv",
      "IncomeBenefits.csv"
    )
  )
  expect_equal(income$stage, c("entry", "exit"))
  expect_equal(income$n_affected, c(2, 0))
  expect_equal(income$n_total, c(4, 1))
  expect_equal(income$status, c("fail", "pass"))
})
