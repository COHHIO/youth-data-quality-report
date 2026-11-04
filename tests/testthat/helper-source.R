# There is no DESCRIPTION to declare `Config/testthat/edition: 3`, so set it
# for the whole test run here.
testthat::local_edition(3, .env = testthat::teardown_env())

# Snapshot tests skip unless NOT_CRAN is set, which devtools does but a bare
# testthat::test_dir() call does not.
withr::local_envvar(
  NOT_CRAN = "true",
  .local_envir = testthat::teardown_env()
)

# Source every function file in R/ so tests run without a package skeleton.
# Files prefixed with two digits are the legacy report scripts, which query
# the database at source time; they are skipped until they are removed.
list.files(
  path = testthat::test_path("..", "..", "R"),
  pattern = "\\.R$",
  full.names = TRUE
) |>
  purrr::discard(\(path) stringr::str_detect(basename(path), "^[0-9]{2}_")) |>
  purrr::walk(source)
