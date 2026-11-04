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
