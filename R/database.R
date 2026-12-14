#' Pull the HMIS data model from the production database
#'
#' @description Wraps `ryha::create_dm()`. `{ryha}` refers to its own
#'   `CountyCodes` dataset without a namespace, so the package is attached
#'   for the duration of the call. Needs the database secrets in the
#'   environment (see `.devcontainer/r-with-secrets.sh`).
#'
#'   The `period` argument is not used to query the database. It makes the
#'   `dm` target depend on the period, so changing the period in
#'   `_config.yml` pulls fresh data. To refresh within the same period, run
#'   `targets::tar_invalidate(dm)`.
#'
#' @param period (List) `start` and `end` dates, from [read_config()].
#'
#' @return (List) Named list of HMIS tables.
pull_dm <- function(period) {
  force(period)

  withr::with_package(
    package = "ryha",
    code = ryha::create_dm(env = "prod")
  )
}
