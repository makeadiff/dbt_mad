{{ config(materialized='table') }}

-- Dalgo-facing presentation model. Column names are display names by design. Nothing in dbt
-- should ref() this model. One row per district plus "All districts", sourced from
-- prod_do_district_summary. Each % follows its count. "District order" puts All districts last:
-- the Dalgo table sorts on it and hides it.

select
    district                        as "District",
    do_name                         as "DO",
    chapters                        as "Chapters",
    active_children                 as "Children",
    children_covered                as "Children with a volunteer",
    pct_children_covered            as "% of children with a volunteer",
    -- R1 (spec §9): inclusive no-volunteer counts, then the smaller no-slot line
    mentoring_circles_with_mentor   as "Mentoring circles with a mentor allocated",
    mentoring_circles_without_volunteer as "Mentoring circles without a mentor allocated",
    children_in_circle_without_volunteer as "Children in a mentoring circle with no mentor",
    mentoring_circles_no_slot       as "Mentoring circles with no day and time set",
    children_in_circle_no_slot      as "Children in a circle with no day and time set",
    chapters_no_slots               as "Chapters with no slots",
    chapters_setup_complete         as "Chapters with setup complete",
    pct_chapters_setup_complete     as "% of chapters with setup complete",
    volunteers_minimum_to_start     as "Minimum volunteers to start sessions",
    volunteers_needed               as "Volunteers needed, one per mentoring circle",
    volunteers_in_chapter           as "Volunteers mapped to a chapter",
    pct_volunteers_not_allocated    as "% of volunteers mapped but not assigned to a mentoring circle",
    volunteers_allocated            as "Volunteers assigned to a mentoring circle",
    pct_volunteers_placed           as "% of volunteers assigned to a mentoring circle",
    leads_chapter_link              as "Leads from chapter links",
    chapters_met_1to5               as "Chapters where every mentoring circle has a volunteer",
    pct_chapters_met_1to5           as "% of chapters where every mentoring circle has a volunteer",
    mentoring_circles_started       as "Mentoring circles started",
    pct_mentoring_circles_started   as "% of mentoring circles started",
    sessions_planned                as "Sessions planned since 1 October",
    sessions_held                   as "Sessions held since 1 October",
    sessions_not_held               as "Sessions not held since 1 October",
    sessions_cancelled              as "Sessions cancelled since 1 October",
    pct_sessions_held               as "% of planned sessions held since 1 October",
    pct_sessions_cancelled          as "% of planned sessions cancelled since 1 October",
    children_grades_5_to_8          as "Active children in grades 5 to 8",
    children_assessed_aser          as "Children assessed for ASER",
    children_not_assessed_aser      as "Children not yet assessed for ASER",
    pct_children_assessed_aser      as "% of children assessed for ASER",
    children_cleared_aser           as "Children who cleared ASER",
    pct_cleared_aser                as "% of assessed children who cleared ASER",
    children_assessed_not_on_list   as "Children assessed, not on the child list",
    district_sort                   as "District order"
from {{ ref('prod_do_district_summary') }}
