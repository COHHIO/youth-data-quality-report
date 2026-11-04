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
list.files(
  path = testthat::test_path("..", "..", "R"),
  pattern = "\\.R$",
  full.names = TRUE
) |>
  purrr::walk(source)
