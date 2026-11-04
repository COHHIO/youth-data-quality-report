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
