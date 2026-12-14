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
    registry = create_element_registry(),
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

fixture_dm_with_services <- function() {
  dm <- make_fixture_dm()
  dm$services <- tibble::tribble(
    ~enrollment_id , ~personal_id , ~organization_id , ~date_provided        , ~type_provided    ,
    "E1"           , "P1"         , 10L              , as.Date("2026-07-15") , "Case management" ,
    "E1"           , "P1"         , 10L              , as.Date("2026-07-01") , "Case management" ,
    "E3"           , "P3"         , 20L              , as.Date("2026-07-20") , "Case management" ,
    "E3"           , "P3"         , 20L              , as.Date("2026-07-25") , "Case management" ,
    "E3"           , "P3"         , 20L              , as.Date("2026-07-10") , "Education"       ,
    "E4"           , "P4"         , 10L              , as.Date("2026-06-01") , "Case management" ,
    "E4"           , "P4"         , 10L              , as.Date("2026-08-01") , "Case management" ,
    "E4"           , "P4"         , 10L              , as.Date("2026-08-15") , "Case management"
  )
  dm
}

test_that("services only count when dated within the enrollment", {
  services <- fixture_check_inputs(dm = fixture_dm_with_services())$services
  row <- function(stage_value, id) {
    dplyr::filter(
      services,
      stage == stage_value,
      enrollment_id == id
    )
  }

  # E1 has services both during and before the enrollment: it has both flags
  expect_equal(row("entry", "E1")$has_service, "Yes")
  expect_equal(row("entry", "E1")$has_service_outside, "Yes")
  # E3 only has services before entry
  expect_equal(row("entry", "E3")$has_service, "No")
  expect_equal(row("entry", "E3")$has_service_outside, "Yes")
  # E4 has one service during and two after exit
  expect_equal(row("exit", "E4")$has_service, "Yes")
  expect_equal(row("exit", "E4")$has_service_outside, "Yes")
})

test_that("safe_exit pairs the safe exit answers with the destination", {
  safe_exit <- fixture_check_inputs()$safe_exit

  expect_equal(safe_exit$enrollment_id, "E4")
  expect_equal(safe_exit$destination, "Rental")
  expect_equal(safe_exit$destination_safe_client, "Yes")
  expect_equal(safe_exit$destination_safe_worker, "Yes")
})

test_that("pregnancy pairs pregnancy status with sex at each stage", {
  pregnancy <- fixture_check_inputs()$pregnancy
  e1 <- dplyr::filter(
    pregnancy,
    stage == "entry",
    enrollment_id == "E1"
  )

  expect_equal(e1$pregnancy_status, "No")
  expect_equal(e1$sex, "Female")
  expect_setequal(pregnancy$stage, c("entry", "exit"))
})

test_that("orphan records are found", {
  orphans <- fixture_check_inputs()$orphan_records |>
    dplyr::arrange(source)

  expect_equal(
    paste(orphans$source, orphans$enrollment_id, sep = "/"),
    c("exit/E9", "income/E8")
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

test_that("ethnicity_selections lists each category once per entry", {
  selections <- fixture_check_inputs()$ethnicity_selections

  expect_equal(
    selections |>
      dplyr::arrange(enrollment_id) |>
      dplyr::mutate(ethnicity = as.character(ethnicity)) |>
      dplyr::select(enrollment_id, ethnicity),
    tibble::tibble(
      enrollment_id = c("E1", "E2"),
      ethnicity = c("White", "Asian")
    )
  )
  expect_true("project_id" %in% names(selections))
  expect_false("Data not collected" %in% levels(selections$ethnicity))
})

test_that("ethnicity_selections keeps every factor level", {
  dm <- make_fixture_dm()
  dm$ethnicity$ethnicity <- factor(
    dm$ethnicity$ethnicity,
    levels = c("Data not collected", "White", "Asian", "Black")
  )
  selections <- build_ethnicity_selections_input(
    dm = dm,
    population = build_population(
      dm = dm,
      period = make_fixture_period()
    )
  )

  expect_equal(levels(selections$ethnicity), c("White", "Asian", "Black"))
})

test_that("missing_records lists required clients per file and stage", {
  missing_records <- fixture_check_inputs()$missing_records
  ids <- function(file_value, stage_value, has_record_value) {
    missing_records |>
      dplyr::filter(
        file == file_value,
        stage == stage_value,
        has_record == has_record_value
      ) |>
      dplyr::pull(enrollment_id) |>
      sort()
  }

  # Health insurance makes every client required in IncomeBenefits.csv
  expect_equal(ids("IncomeBenefits.csv", "entry", FALSE), c("E3", "E5"))
  expect_equal(ids("IncomeBenefits.csv", "entry", TRUE), c("E1", "E2"))
  # Only heads of household and/or adults are required in the others
  expect_equal(ids("EmploymentEducation.csv", "entry", FALSE), "E3")
  # A domestic violence record counts for HealthAndDV.csv
  expect_equal(ids("HealthAndDV.csv", "entry", FALSE), character())
  expect_equal(ids("HealthAndDV.csv", "exit", FALSE), "E4")
})
