{{ config(materialized='table') }}

-- Dalgo-facing presentation model. Column names are display names by design. Nothing in dbt
-- should ref() this model. The Baseline tab's chapter table, ASER only (DO spec §4 rulings, Akshay
-- 13 Dec): one row per chapter, sourced from prod_do_baseline_chapters, with the same filter columns
-- as prod_do_chapters_display (Chapter, City, Chapter organiser, District, DO). The same columns,
-- under the same names, as the CCI dashboard's prod_cci_baseline_display, plus "Children assessed,
-- not on the child list" (sheet children picked as "Child not on this list" with no name match: in
-- no total or %, ruling 4). Counts children, not forms. Dalgo sorts on "Children not yet assessed
-- for ASER", most first.

select
    chapter_name                    as "Chapter",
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
from {{ ref('prod_do_baseline_chapters') }}
