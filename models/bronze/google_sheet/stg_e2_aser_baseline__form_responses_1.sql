{{ config(materialized='table') }}

-- E2 ASER baseline sheet, tab "Form Responses 1" (DO spec §4, synced 2026-12-13): one row per
-- child a volunteer assessed. Every raw column lands as text; renamed and cast here, nothing else.
--
-- The form has one "Child name (Child ID)" dropdown per school, which the connector names by sheet
-- column (Child_name__Child_ID__F1 ... __BN1, 61 on 13 Dec). They are carried as they land, read from
-- the raw table at run time so a school added to the form comes through with no change here. Exactly
-- one is filled per row: "Name (ID)", or "Child not on this list" (the name is then in
-- child_name_not_on_list). Unpacked in int_google_sheet__e2_aser_baseline.
--
-- Personal data: child, volunteer and CHO names and the email address stop at silver; nothing in
-- gold selects them. Timestamp is M/D/YYYY H:MM:SS.

{%- set child_columns = [] -%}
{%- if execute -%}
    {%- for col in adapter.get_columns_in_relation(source('e2_aser_baseline', 'Form_Responses_1')) -%}
        {%- if col.name.startswith('Child_name__Child_ID__') -%}
            {%- do child_columns.append(col.name) -%}
        {%- endif -%}
    {%- endfor -%}
{%- endif %}

select
    case when trim("Timestamp") ~ '^\d{1,2}/\d{1,2}/\d{4} \d{1,2}:\d{2}:\d{2}$'
         then to_timestamp(trim("Timestamp"), 'FMMM/FMDD/YYYY FMHH24:MI:SS')::timestamp
    end                                                                     as submitted_at,
    nullif(trim("Email_Address"), '')                                       as email_address,
    nullif(trim("Student_Grade"), '')                                       as student_grade,
    nullif(trim("Name_of_the_CHO"), '')                                     as cho_name,
    nullif(trim("Name_of_the_Volunteer"), '')                               as volunteer_name,
    nullif(trim("Full_Name_of_the_Child"), '')                              as child_full_name,
    nullif(trim("Name_of_the_school_CCI"), '')                              as school_name,
    nullif(trim("Child_s_full_name__not_on_the_list_"), '')                 as child_name_not_on_list,
    nullif(trim("Did_the_child_clear_all_the_levels_of_the_ASER_Baseline__"), '')
                                                                            as aser_cleared_answer,
{%- for c in child_columns %}
    "{{ c }}",
{%- endfor %}
    "_airbyte_raw_id",
    "_airbyte_extracted_at"::timestamp                                      as _airbyte_extracted_at,
    "_airbyte_meta",
    "_airbyte_generation_id"
from {{ source('e2_aser_baseline', 'Form_Responses_1') }}
