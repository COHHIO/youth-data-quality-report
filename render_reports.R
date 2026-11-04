config <- yaml::read_yaml("_config.yml")

config$organizations[[1]]$programs <- purrr::map(
    config,
    function(organization) {
        purrr::map(organization, "programs")
    }
) |>
    unlist() |>
    unname()

purrr::walk(.x = config$organizations, function(grantee) {
    quarto::quarto_render(
        input = "report.qmd",
        output_format = "typst",
        output_file = paste0("Data Quality Report - ", grantee$name),
        execute_params = list(
            period_start_date = "2026-07-01",
            period_end_date = "2026-09-30",
            grantee = grantee
        )
    )
})


quarto::quarto_render(
    input = "report.qmd",
    output_format = "typst",
    output_file = "report3.pdf",
    execute_params = list(
        period_start_date = "2025-07-01",
        period_end_date = "2025-09-30",
        grantee = list(
            name = "All Grantees"
        )
    )
)

quarto::quarto_render(
    input = "report.qmd",
    output_format = "typst",
    output_file = "Data Quality Report - Family & Community Services Inc.pdf",
    execute_params = list(
        period_start_date = "2026-04-01",
        period_end_date = "2026-06-30",
        grantee = list(
            name = "Family & Community Services, Inc.",
            programs = c(
                "Geauga - Axess Family Services Inc - Next Step - ODH SSO",
                "Geauga - Axess Family Services Inc - Next Step - ODH TH",
                "Geauga - Family & Community Services Inc - Next Step - ODH SSO",
                "Geauga - Family & Community Services Inc - Next Step - ODH TH"
            )
        )
    )
)
