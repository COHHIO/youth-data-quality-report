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
