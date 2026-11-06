test_that("constants have the exact labels", {
  expect_equal(
    id_columns(),
    c("enrollment_id", "personal_id", "organization_id")
  )
  expect_equal(
    standard_non_response_values(),
    c(
      "Client doesn't know",
      "Client prefers not to answer",
      "Data not collected"
    )
  )
  expect_equal(response_label(), "Client provided an answer")
})

test_that("fixture dm has every table", {
  dm <- make_fixture_dm()

  expect_setequal(
    names(dm),
    c(
      "project",
      "client",
      "enrollment",
      "exit",
      "income",
      "benefits",
      "disabilities",
      "domestic_violence",
      "education",
      "employment",
      "health",
      "services",
      "ethnicity"
    )
  )
  expect_equal(nrow(dm$enrollment), 6)
})
