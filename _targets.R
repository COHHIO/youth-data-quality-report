# Data preparation pipeline for the Youth Data Quality Report.
#
# Prepares period-level data for every project once. The report reads the
# `report_data` target and filters it to one grantee. Run with
# `targets::tar_make()` in an R session that has the database secrets.

library(targets)

# Files prefixed with two digits are the legacy report scripts, which query
# the database at source time; they are skipped until they are removed.
tar_source(
  files = list.files(
    path = "R",
    pattern = "^[a-z].*\\.R$",
    full.names = TRUE
  )
)

list(
  tar_target(
    name = config_file,
    command = "_config.yml",
    format = "file"
  ),
  tar_target(
    name = config,
    command = read_config(file = config_file)
  ),
  # A separate target, so that editing the grantee mapping does not pull the
  # database again; only a change of period does.
  tar_target(
    name = period,
    command = config$period
  ),
  tar_target(
    name = dm,
    command = pull_dm(period = period)
  ),
  tar_target(
    name = config_coverage,
    command = check_config_coverage(
      dm = dm,
      config = config
    )
  ),
  tar_target(
    name = population,
    command = build_population(
      dm = dm,
      period = period
    )
  ),
  tar_target(
    name = element_registry,
    command = create_element_registry()
  ),
  tar_target(
    name = sources,
    command = build_sources(
      dm = dm,
      population = population
    )
  ),
  tar_target(
    name = responses,
    command = build_responses(
      registry = element_registry,
      sources = sources,
      population = population
    )
  ),
  tar_target(
    name = check_inputs,
    command = build_check_inputs(
      dm = dm,
      population = population,
      sources = sources,
      period = period
    )
  ),
  tar_target(
    name = report_data,
    command = bundle_report_data(
      config = config,
      population = population,
      registry = element_registry,
      responses = responses,
      check_inputs = check_inputs
    )
  )
)
