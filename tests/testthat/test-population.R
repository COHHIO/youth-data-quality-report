test_that("build_population selects entries in period", {
  population <- build_population(
    dm = make_fixture_dm(),
    period = make_fixture_period()
  )

  expect_setequal(population$entries$enrollment_id, c("E1", "E2", "E3", "E5"))
  expect_equal(population$exits$enrollment_id, "E4")
  expect_type(population$entries$project_id, "character")
})

test_that("build_population sets universe flags", {
  population <- build_population(
    dm = make_fixture_dm(),
    period = make_fixture_period()
  )
  flags <- population$entries |>
    dplyr::arrange(enrollment_id) |>
    dplyr::select(is_adult, is_hoh, is_hoh_and_or_adult)

  expect_equal(flags$is_adult, c("Yes", "No", "No", "Unknown"))
  expect_equal(flags$is_hoh, c("Yes", "No", "Yes", "Unknown"))
  expect_equal(flags$is_hoh_and_or_adult, c("Yes", "No", "Yes", "Unknown"))
})

test_that("build_population includes boundary dates", {
  dm <- make_fixture_dm()
  dm$enrollment <- dm$enrollment |>
    dplyr::mutate(
      entry_date = dplyr::if_else(
        enrollment_id == "E2",
        as.Date("2026-07-01"),
        entry_date
      )
    )
  dm$exit <- dm$exit |>
    dplyr::mutate(
      exit_date = dplyr::if_else(
        enrollment_id == "E4",
        as.Date("2026-09-30"),
        exit_date
      )
    )
  population <- build_population(
    dm = dm,
    period = make_fixture_period()
  )

  expect_true("E2" %in% population$entries$enrollment_id)
  expect_true("E4" %in% population$exits$enrollment_id)
})

test_that("filter_universe keeps the right rows", {
  entries <- build_population(
    dm = make_fixture_dm(),
    period = make_fixture_period()
  )$entries

  expect_setequal(
    filter_universe(
      data = entries,
      universe = "hoh_and_or_adult"
    )$enrollment_id,
    c("E1", "E3")
  )
  expect_equal(
    filter_universe(data = entries, universe = "adults")$enrollment_id,
    "E1"
  )
  expect_equal(
    nrow(filter_universe(data = entries, universe = "all_clients")),
    4
  )
  expect_snapshot(
    filter_universe(data = entries, universe = "kids"),
    error = TRUE
  )
})

test_that("compute_age counts the birthday itself", {
  expect_equal(
    compute_age(
      dob = as.Date("2008-07-02"),
      date = as.Date("2026-07-02")
    ),
    18
  )
  expect_equal(
    compute_age(
      dob = as.Date("2008-07-03"),
      date = as.Date("2026-07-02")
    ),
    17
  )
  expect_true(is.na(compute_age(
    dob = as.Date(NA),
    date = as.Date("2026-07-02")
  )))
})

fixture_flow_population <- function() {
  population <- build_population(
    dm = make_fixture_dm(),
    period = make_fixture_period()
  )
  population
}

test_that("compute_length_of_stay bins days and drops negative stays", {
  population <- fixture_flow_population()
  check_inputs <- list(
    exit_dates = tibble::tibble(
      enrollment_id = c("E1", "E4", "E7", "E3"),
      personal_id = c("P1", "P4", "P4", "P3"),
      organization_id = c(10L, 10L, 10L, 20L),
      project_id = "1",
      entry_date = as.Date(c("2026-07-05", "2026-05-01", "2025-01-01", "2026-08-01")),
      exit_date = as.Date(c("2026-07-05", "2026-07-20", "2026-07-02", "2026-07-30"))
    )
  )
  stays <- compute_length_of_stay(
    check_inputs = check_inputs,
    population = population
  )

  expect_equal(stays$days, c(0, 80, 547))
  expect_equal(
    as.character(stays$bin),
    c("Same day", "1 to 3 months", "1 to 2 years")
  )
  expect_equal(stays$entered_in_period, c(TRUE, FALSE, FALSE))
})


test_that("bin_length_of_stay puts each bound in the longer bin", {
  entry <- as.Date("2026-01-31")
  exits <- as.Date(c(
    "2026-01-31", "2026-02-01", "2026-02-07", "2026-02-27", "2026-02-28",
    "2026-04-29", "2026-04-30", "2026-07-31", "2027-01-31", "2028-01-31"
  ))

  expect_equal(
    as.character(bin_length_of_stay(entry_date = entry, exit_date = exits)),
    c(
      "Same day", "1 day to 1 week", "1 week to 1 month", "1 week to 1 month",
      "1 to 3 months", "1 to 3 months", "3 to 6 months", "6 to 12 months",
      "1 to 2 years", "2 years or more"
    )
  )
})
