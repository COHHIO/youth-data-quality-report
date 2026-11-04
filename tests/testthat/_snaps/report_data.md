# read_report_data asks for tar_make when the store is missing

    Code
      read_report_data(store = file.path(tempdir(), "no-store"))
    Condition
      Error in `read_report_data()`:
      ! The report_data target has not been built.
      i Run `targets::tar_make()` before rendering the report.

