# Read data
# dm <- readRDS("data/dm_20260511.rds")
library(ryha)
dm <- create_dm("prod")

# Get entries and exits in period
entries_in_period <- dm$enrollment |>
    dplyr::select(
        enrollment_id,
        personal_id,
        organization_id,
        project_id,
        entry_date
    ) |>
    dplyr::filter(
        entry_date >= period_start_date & entry_date <= period_end_date
    )

exits_in_period <- dm$exit |>
    dplyr::select(enrollment_id, personal_id, organization_id, exit_date) |>
    dplyr::filter(
        exit_date >= period_start_date & exit_date <= period_end_date
    )

if (grantee != "All Grantees") {
    selected_projects <- dm$project |>
        dplyr::filter(project_name %in% programs) |>
        dplyr::pull(project_id)

    entries_in_period <- entries_in_period |>
        dplyr::filter(project_id %in% selected_projects)

    exits_in_period <- exits_in_period |>
        dplyr::left_join(
            y = dm$enrollment |> dplyr::select(enrollment_id, project_id),
            by = "enrollment_id"
        ) |>
        dplyr::filter(project_id %in% selected_projects)
}

# Process all enrollment client data
processed_enrollment_client <- dm$enrollment |>
    dplyr::left_join(
        y = dm$client,
        by = c("personal_id", "organization_id")
    ) |>
    dplyr::mutate(
        age = lubridate::time_length(
            difftime(entry_date, dob),
            "years"
        ) |>
            floor(),
        age_grouped = dplyr::case_when(
            age >= 25 ~ "25+",
            age >= 18 & age <= 24 ~ "18-24",
            age >= 14 & age <= 17 ~ "14-17",
            age >= 6 & age <= 13 ~ "6-13",
            age >= 0 & age <= 5 ~ "0-5",
            TRUE ~ "Data not collected"
        ) |>
            factor(
                levels = c(
                    "Data not collected",
                    "0-5",
                    "6-13",
                    "14-17",
                    "18-24",
                    "25+"
                )
            ),
        is_adult = dplyr::case_when(
            age >= 18 ~ "Yes",
            age < 18 ~ "No",
            TRUE ~ "Unknown"
        ) |>
            factor(levels = c("Yes", "No", "Unknown")),
        is_hoh = dplyr::case_when(
            relationship_to_ho_h == "Self (head of household)" ~ "Yes",
            relationship_to_ho_h %in%
                "Data not collected" ~ "Unknown",
            TRUE ~ "No"
        ) |>
            factor(levels = c("Yes", "No", "Unknown")),
        is_hoh_and_or_adult = dplyr::case_when(
            is_adult == "Yes" | is_hoh == "Yes" ~ "Yes",
            is_adult == "No" & is_hoh == "No" ~ "No",
            TRUE ~ "Unknown"
        ) |>
            factor(levels = c("Yes", "No", "Unknown")),
        ssn_data_quality = factor(
            ssn_data_quality,
            levels = c(
                "Full SSN reported",
                "Approximate or partial SSN reported",
                "Client doesn't know",
                "Client prefers not to answer",
                "Data not collected"
            )
        ),
        ssn_length = dplyr::case_when(
            ssn == "Data not collected" ~ "No Digits",
            (stringr::str_length(ssn) / 4) == 9 ~ "9 Digits",
            TRUE ~ "1 to 8 Digits"
        ) |>
            factor(levels = c("9 Digits", "1 to 8 Digits", "No Digits"))
    )

# Head of Household and Adult identification
data_hoh_and_or_adult <- processed_enrollment_client |>
    dplyr::select(
        enrollment_id,
        personal_id,
        organization_id,
        is_adult,
        is_hoh,
        is_hoh_and_or_adult
    )

# Process period enrollment client data
data_enrollment_client <- processed_enrollment_client |>
    dplyr::semi_join(
        entries_in_period,
        by = c("enrollment_id", "personal_id", "organization_id")
    )

# Process education data
data_education_entry <- process_program_specific_data_element(
    data_element = dm$education,
    enrollments = entries_in_period,
    stage = "Project start",
    data_hoh_and_or_adult = data_hoh_and_or_adult
)

data_education_exit <- process_program_specific_data_element(
    data_element = dm$education,
    enrollments = exits_in_period,
    stage = "Project exit",
    data_hoh_and_or_adult = data_hoh_and_or_adult
)

# Process employment data
data_employment_entry <- process_program_specific_data_element(
    data_element = dm$employment,
    enrollments = entries_in_period,
    stage = "Project start",
    data_hoh_and_or_adult = data_hoh_and_or_adult
)

data_employment_exit <- process_program_specific_data_element(
    data_element = dm$employment,
    enrollments = exits_in_period,
    stage = "Project exit",
    data_hoh_and_or_adult = data_hoh_and_or_adult
)

# Process health data
data_health_entry <- process_program_specific_data_element(
    data_element = dm$health,
    enrollments = entries_in_period,
    stage = "Project start",
    data_hoh_and_or_adult = data_hoh_and_or_adult
)

data_health_exit <- process_program_specific_data_element(
    data_element = dm$health,
    enrollments = exits_in_period,
    stage = "Project exit",
    data_hoh_and_or_adult = data_hoh_and_or_adult
)

# Process health conditions and disabilities data
data_health_conditions_and_disabilites <- dm$disabilities |>
    dplyr::distinct() |>
    # Complete missing responses
    dplyr::mutate(
        disability_response = dplyr::case_when(
            disability_response %in%
                c(
                    "Yes",
                    "No",
                    "Alcohol use disorder",
                    "Drug use disorder",
                    "Both alcohol and drug use disorders"
                ) ~ "Client provided a response",
            TRUE ~ disability_response
        ) |>
            factor(
                levels = c(
                    "Client provided a response",
                    "Client doesn't know",
                    "Client prefers not to answer",
                    "Data not collected"
                )
            )
    ) |>
    tidyr::pivot_wider(
        names_from = disability_type,
        values_from = disability_response
    ) |>
    dplyr::mutate(
        dplyr::across(
            dplyr::where(is.factor),
            ~ tidyr::replace_na(.x, "Data not collected")
        )
    ) |>
    tidyr::pivot_longer(
        cols = c(
            "Physical Disability",
            "Developmental Disability",
            "Chronic Health Condition",
            "HIV/AIDS",
            "Mental Health Disorder",
            "Substance Use Disorder"
        ),
        names_to = "disability_type",
        values_to = "disability_response"
    )

data_health_conditions_and_disabilites_entry <- process_program_specific_data_element(
    data_element = data_health_conditions_and_disabilites,
    enrollments = entries_in_period,
    stage = "Project start"
)

data_health_conditions_and_disabilites_exit <- process_program_specific_data_element(
    data_element = data_health_conditions_and_disabilites,
    enrollments = exits_in_period,
    stage = "Project exit"
)

## Physical Disability
data_physical_disability_entry <- data_health_conditions_and_disabilites_entry |>
    dplyr::filter(disability_type == "Physical Disability") |>
    dplyr::rename(physical_disability = disability_response)

data_physical_disability_exit <- data_health_conditions_and_disabilites_exit |>
    dplyr::filter(disability_type == "Physical Disability") |>
    dplyr::rename(physical_disability = disability_response)

## Developmental Disability
data_developmental_disability_entry <- data_health_conditions_and_disabilites_entry |>
    dplyr::filter(disability_type == "Developmental Disability") |>
    dplyr::rename(developmental_disability = disability_response)

data_developmental_disability_exit <- data_health_conditions_and_disabilites_exit |>
    dplyr::filter(disability_type == "Developmental Disability") |>
    dplyr::rename(developmental_disability = disability_response)

## Chronic Health Condition
data_chronic_health_condition_entry <- data_health_conditions_and_disabilites_entry |>
    dplyr::filter(disability_type == "Chronic Health Condition") |>
    dplyr::rename(chronic_health_condition = disability_response)

data_chronic_health_condition_exit <- data_health_conditions_and_disabilites_exit |>
    dplyr::filter(disability_type == "Chronic Health Condition") |>
    dplyr::rename(chronic_health_condition = disability_response)

## HIV/AIDS
data_hiv_aids_entry <- data_health_conditions_and_disabilites_entry |>
    dplyr::filter(disability_type == "HIV/AIDS") |>
    dplyr::rename(hiv_aids = disability_response)

data_hiv_aids_exit <- data_health_conditions_and_disabilites_exit |>
    dplyr::filter(disability_type == "HIV/AIDS") |>
    dplyr::rename(hiv_aids = disability_response)

## Mental Health Disorder
data_mental_health_disorder_entry <- data_health_conditions_and_disabilites_entry |>
    dplyr::filter(disability_type == "Mental Health Disorder") |>
    dplyr::rename(mental_health_disorder = disability_response)

data_mental_health_disorder_exit <- data_health_conditions_and_disabilites_exit |>
    dplyr::filter(disability_type == "Mental Health Disorder") |>
    dplyr::rename(mental_health_disorder = disability_response)

## Substance Use Disorder
data_substance_use_disorder_entry <- data_health_conditions_and_disabilites_entry |>
    dplyr::filter(disability_type == "Substance Use Disorder") |>
    dplyr::rename(substance_use_disorder = disability_response)

data_substance_use_disorder_exit <- data_health_conditions_and_disabilites_exit |>
    dplyr::filter(disability_type == "Substance Use Disorder") |>
    dplyr::rename(substance_use_disorder = disability_response)

# Process domestic violence data
data_domestic_violence_entry <- process_program_specific_data_element(
    data_element = dm$domestic_violence,
    enrollments = entries_in_period,
    stage = "Project start",
    data_hoh_and_or_adult = data_hoh_and_or_adult
)

# Process exit data
data_exit <- process_program_specific_data_element(
    data_element = dm$exit,
    enrollments = exits_in_period,
    data_hoh_and_or_adult = data_hoh_and_or_adult
)

# Process income data
data_income_entry <- process_program_specific_data_element(
    data_element = dm$income,
    enrollments = entries_in_period,
    stage = "Project start",
    data_hoh_and_or_adult = data_hoh_and_or_adult
)

data_income_exit <- process_program_specific_data_element(
    data_element = dm$income,
    enrollments = exits_in_period,
    stage = "Project exit",
    data_hoh_and_or_adult = data_hoh_and_or_adult
)

income_sources <- c(
    "earned",
    "unemployment",
    "ssi",
    "ssdi",
    "va_disability_service",
    "va_disability_non_service",
    "private_disability",
    "workers_comp",
    "tanf",
    "ga",
    "soc_sec_retirement",
    "pension",
    "child_support",
    "alimony",
    "other_income_source"
)

data_detail_income_entry <- data_income_entry |>
    dplyr::mutate(
        has_total_monthly_income = dplyr::case_when(
            total_monthly_income != 0 ~ "Yes",
            TRUE ~ "No"
        )
    ) |>
    process_income_benefits_insurance_data(
        any_source_column = "income_from_any_source",
        source_columns = income_sources
    )

data_detail_income_exit <- data_income_exit |>
    dplyr::mutate(
        has_total_monthly_income = dplyr::case_when(
            total_monthly_income != 0 ~ "Yes",
            TRUE ~ "No"
        )
    ) |>
    process_income_benefits_insurance_data(
        any_source_column = "income_from_any_source",
        source_columns = income_sources
    )

# Process benefits data
data_benefits_entry <- process_program_specific_data_element(
    data_element = dm$benefits,
    enrollments = entries_in_period,
    stage = "Project start",
    data_hoh_and_or_adult = data_hoh_and_or_adult
)

data_benefits_exit <- process_program_specific_data_element(
    data_element = dm$benefits,
    enrollments = exits_in_period,
    stage = "Project exit",
    data_hoh_and_or_adult = data_hoh_and_or_adult
)

benefits_sources <- c(
    "snap",
    "wic",
    "tanf_child_care",
    "tanf_transportation",
    "other_tanf",
    "other_benefits_source"
)

data_detail_benefits_entry <- data_benefits_entry |>
    process_income_benefits_insurance_data(
        any_source_column = "benefits_from_any_source",
        source_columns = benefits_sources
    )

data_detail_benefits_exit <- data_benefits_exit |>
    process_income_benefits_insurance_data(
        any_source_column = "benefits_from_any_source",
        source_columns = benefits_sources
    )

# Process health insurance
data_health_insurance_entry <- process_program_specific_data_element(
    data_element = dm$benefits,
    enrollments = entries_in_period,
    stage = "Project start"
)

data_health_insurance_exit <- process_program_specific_data_element(
    data_element = dm$benefits,
    enrollments = exits_in_period,
    stage = "Project exit"
)

health_insurance_sources <- c(
    "medicaid",
    "medicare",
    "schip",
    "vha_services",
    "employer_provided",
    "cobra",
    "private_pay",
    "state_health_ins",
    "indian_health_services",
    "other_insurance"
)

data_detail_health_insurance_entry <- data_health_insurance_entry |>
    process_income_benefits_insurance_data(
        any_source_column = "insurance_from_any_source",
        source_columns = health_insurance_sources
    )

data_detail_health_insurance_exit <- data_health_insurance_exit |>
    process_income_benefits_insurance_data(
        any_source_column = "insurance_from_any_source",
        source_columns = health_insurance_sources
    )

# Process services data
# Services are recorded per occurrence, so any service record for an
# enrollment (regardless of date provided) counts as a service provided
enrollments_with_services <- dm$services |>
    dplyr::filter(!is.na(type_provided)) |>
    dplyr::distinct(enrollment_id, personal_id, organization_id) |>
    dplyr::mutate(has_service = "Yes")

flag_enrollments_with_services <- function(enrollments) {
    data_hoh_and_or_adult |>
        dplyr::semi_join(
            y = enrollments,
            by = c("enrollment_id", "personal_id", "organization_id")
        ) |>
        dplyr::filter(is_hoh_and_or_adult == "Yes") |>
        dplyr::left_join(
            y = enrollments_with_services,
            by = c("enrollment_id", "personal_id", "organization_id")
        ) |>
        dplyr::mutate(has_service = tidyr::replace_na(has_service, "No"))
}

data_services_entry <- flag_enrollments_with_services(entries_in_period)

data_services_exit <- flag_enrollments_with_services(exits_in_period)
