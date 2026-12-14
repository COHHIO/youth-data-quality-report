test_that("report_file_name names the grantee and period", {
  expect_equal(
    report_file_name(
      grantee_name = "Family & Community Services, Inc.",
      period = make_fixture_period()
    ),
    "Data Quality Report - Family & Community Services, Inc. - 2026-07-01 to 2026-09-30.pdf"
  )
})
