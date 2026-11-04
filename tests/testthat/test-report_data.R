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
  expect_false("3" %in% filtered$check_inputs$record_match$project_id)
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
    describe_report_scope(grantee = config$grantees[[1]]),
    "This Data Quality Report examines data collected by all grantees across all of their programs."
  )
  expect_equal(
    describe_report_scope(grantee = config$grantees[[2]]),
    "This Data Quality Report examines data collected by the **Grantee A** grantee across the following program(s):\n\n- Project A\n- Project B"
  )
})

test_that("show_element prints the chart and returns the table", {
  report_data <- fixture_bundle()
  png_file <- withr::local_tempfile(fileext = ".png")
  grDevices::png(png_file)
  on.exit(grDevices::dev.off(), add = TRUE)

  table <- show_element(
    report_data = report_data,
    element = "physical_disability"
  )

  expect_s3_class(table, "gt_tbl")
})

test_that("describe_report_scope handles a grantee without programs", {
  grantee <- list(
    name = "Grantee B",
    projects = tibble::tibble(id = character(), name = character()),
    project_ids = character(),
    is_all_grantees = FALSE
  )

  expect_equal(
    describe_report_scope(grantee = grantee),
    "This Data Quality Report examines data collected by the **Grantee B** grantee, which has no programs assigned in `_config.yml`."
  )
})

test_that("filter_report_data scopes duplicate records to the grantee", {
  project_1 <- filter_report_data(
    report_data = fixture_bundle(),
    project_ids = "1",
    is_all_grantees = FALSE
  )
  project_2 <- filter_report_data(
    report_data = fixture_bundle(),
    project_ids = "2",
    is_all_grantees = FALSE
  )

  expect_equal(nrow(project_1$check_inputs$duplicates), 1)
  expect_equal(nrow(project_2$check_inputs$duplicates), 0)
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
