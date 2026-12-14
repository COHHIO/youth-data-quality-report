fixture_bundle <- function() {
  dm <- make_fixture_dm()
  config <- make_fixture_config()
  population <- build_population(
    dm = dm,
    period = config$period
  )
  sources <- build_sources(
    dm = dm,
    population = population
  )
  registry <- create_element_registry()
  bundle_report_data(
    config = config,
    population = population,
    registry = registry,
    responses = build_responses(
      registry = registry,
      sources = sources,
      population = population
    ),
    check_inputs = build_check_inputs(
      dm = dm,
      population = population,
      sources = sources,
      registry = registry,
      period = config$period
    )
  )
}

test_that("bundle_report_data holds everything the report reads", {
  expect_setequal(
    names(fixture_bundle()),
    c("period", "population", "registry", "responses", "check_inputs")
  )
})

test_that("filter_report_data keeps the grantee's projects", {
  filtered <- filter_report_data(
    report_data = fixture_bundle(),
    project_ids = c("1", "2"),
    is_all_grantees = FALSE
  )

  expect_setequal(
    filtered$population$entries$enrollment_id,
    c("E1", "E2", "E3")
  )
  expect_false("3" %in% filtered$responses$project_id)
  expect_false("3" %in% filtered$check_inputs$exit_dates$project_id)
  expect_equal(filtered$registry, fixture_bundle()$registry)
})

test_that("filter_report_data matches project ids across types", {
  by_character <- filter_report_data(
    report_data = fixture_bundle(),
    project_ids = c("1", "2"),
    is_all_grantees = FALSE
  )
  by_integer <- filter_report_data(
    report_data = fixture_bundle(),
    project_ids = c(1L, 2L),
    is_all_grantees = FALSE
  )

  expect_equal(by_integer, by_character)
})

test_that("filter_report_data drops orphans unless all grantees", {
  grantee <- filter_report_data(
    report_data = fixture_bundle(),
    project_ids = c("1", "2"),
    is_all_grantees = FALSE
  )
  all_grantees <- filter_report_data(
    report_data = fixture_bundle(),
    project_ids = c("1", "2", "4", "99"),
    is_all_grantees = TRUE
  )

  expect_null(grantee$check_inputs$orphan_records)
  expect_equal(nrow(all_grantees$check_inputs$orphan_records), 2)
})

test_that("read_report_data asks for tar_make when the store is missing", {
  expect_snapshot(
    read_report_data(
      period = make_fixture_period(),
      store = file.path(tempdir(), "no-store")
    ),
    error = TRUE
  )
})

test_that("describe_report_scope names the grantee and programs", {
  config <- make_fixture_config()

  expect_equal(
    describe_report_scope(
      grantee = config$grantees[[2]],
      config = config
    ),
    "This Data Quality Report examines data collected by the **Grantee A** grantee across the following program(s):\n\n- Project A\n- Project B"
  )
})

test_that("describe_report_scope handles a grantee without programs", {
  grantee <- list(
    name = "Grantee B",
    projects = tibble::tibble(id = character(), name = character()),
    project_ids = character(),
    is_all_grantees = FALSE
  )

  expect_equal(
    describe_report_scope(
      grantee = grantee,
      config = make_fixture_config()
    ),
    "This Data Quality Report examines data collected by the **Grantee B** grantee, which has no programs assigned in `_config.yml`."
  )
})

test_that("describe_report_scope lists the grantees in All Grantees", {
  config <- make_fixture_config()
  config$grantees <- c(
    config$grantees,
    list(
      list(
        name = "Grantee B",
        projects = tibble::tibble(id = character(), name = character()),
        project_ids = character(),
        is_all_grantees = FALSE
      )
    )
  )

  expect_equal(
    describe_report_scope(
      grantee = config$grantees[[1]],
      config = config
    ),
    paste0(
      "This Data Quality Report examines data collected by all grantees across all of their programs. It covers the following grantees:\n\n",
      "- Grantee A (2 programs)\n",
      "- Family & Community Services, Inc. (2 programs)\n\n",
      "Grantee B has no programs assigned in `_config.yml`, so it is not included."
    )
  )
})

test_that("check_report_period rejects a store built for another period", {
  report_data <- fixture_bundle()

  expect_no_error(
    check_report_period(
      report_data = report_data,
      period = make_fixture_period()
    )
  )
  expect_snapshot(
    check_report_period(
      report_data = report_data,
      period = list(
        start = as.Date("2026-10-01"),
        end = as.Date("2026-12-31")
      )
    ),
    error = TRUE
  )
})
