# Render Data Quality Reports for the period in `_config.yml`.
#
# Run `targets::tar_make()` first; rendering only reads the `report_data`
# target. PDFs are written to `_output/`.

source("R/config.R")
source("R/render.R")

config <- read_config(file = "_config.yml")

# Render a single report ------------------------------------------------------
# Not run when this file is sourced. Run the lines inside interactively.
if (FALSE) {
  # One grantee: the name must match `_config.yml` exactly
  render_report(
    grantee_name = "Summit County Health District",
    period = config$period
  )
  render_report(
    grantee_name = "Zepf Center",
    period = config$period
  )

  # All Grantees
  render_report(
    grantee_name = "All Grantees",
    period = config$period
  )

  # The grantee names you can use
  purrr::map_chr(config$grantees, "name")
}

# Look up project IDs ---------------------------------------------------------
# Not run when this file is sourced. Lists every project in the data with its
# ID, its grantee in `_config.yml` (if any), and its entries and exits in the
# period. Reads the cached `dm` target, so it needs no database connection.
if (FALSE) {
  source("R/aaa.R")
  source("R/population.R")
  dm <- targets::tar_read(dm)

  # Grouped by grantee, then the projects no grantee lists
  print_projects(
    dm = dm,
    config = config
  )

  # Only active projects missing from the config
  print_projects(
    dm = dm,
    config = config,
    which = "not_in_config",
    active_only = TRUE
  )

  # The same as a data frame, to filter or search
  list_projects(
    dm = dm,
    config = config
  )
}

# Render every report ---------------------------------------------------------
# One per grantee with projects, plus All Grantees.
purrr::walk(
  grantees_to_render(config = config),
  function(grantee) {
    render_report(
      grantee_name = grantee$name,
      period = config$period
    )
  }
)
