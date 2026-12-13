{{ config(materialized='table') }}

-- Dalgo-facing presentation model. Column names are display names by design. Nothing in dbt
-- should ref() this model. The CCI Baseline tab's table, ASER only (DO spec §4 rulings, Akshay
-- 13 Dec): one row per CCI from prod_cci_baseline_chapters, with the same filter columns as
-- prod_cci_chapters_display (CCI, City, Chapter organiser, District, DO). The same columns, under
-- the same names, as School's prod_do_baseline_display, including "Children assessed, not on the
-- child list" (new form's "Child not on this list" with no name match: in no total or %). Grades 5 to 8 only (E1 spec §8 2026-11-13).
-- Counts children, not forms.

select
    chapter_name                    as "CCI",
    city                            as "City",
    cho_name                        as "Chapter organiser",
    district                        as "District",
    do_name                         as "DO",
    children_grades_5_to_8          as "Active children in grades 5 to 8",
    children_assessed_aser          as "Children assessed for ASER",
    children_not_assessed_aser      as "Children not yet assessed for ASER",
    pct_children_assessed_aser      as "% of children assessed for ASER",
    children_cleared_aser           as "Children who cleared ASER",
    pct_cleared_aser                as "% of assessed children who cleared ASER",
    children_assessed_not_on_list   as "Children assessed, not on the child list"
from {{ ref('prod_cci_baseline_chapters') }}
