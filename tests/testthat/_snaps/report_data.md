# read_report_data asks for tar_make when the store is missing

    Code
      read_report_data(period = make_fixture_period(), store = file.path(tempdir(),
      "no-store"))
    Condition
      Error in `read_report_data()`:
      ! The report_data target has not been built.
      i Run `targets::tar_make()` before rendering the report.

# check_report_period rejects a store built for another period

    Code
      check_report_period(report_data = report_data, period = list(start = as.Date(
        "2026-10-01"), end = as.Date("2026-12-31")))
    Condition
      Error in `check_report_period()`:
      ! The report_data target was built for another period.
      x Built for 2026-07-01 to 2026-09-30; '_config.yml' has 2026-10-01 to 2026-12-31.
      i Run `targets::tar_make()` before rendering the report.

