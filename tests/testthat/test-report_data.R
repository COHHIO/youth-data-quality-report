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
