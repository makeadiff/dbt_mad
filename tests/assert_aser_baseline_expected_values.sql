{{ config(severity='warn') }}

-- Expected national ASER baseline values at the dev build of 13 Dec 2026 (DO spec §4 rulings).
-- Warn, never error: both sheets and DOTS grow daily, so a changed count must not fail a prod run.
-- A warning means re-check, not that the model is wrong.
-- E2: 3,061 children in grades 5 to 8, 420 assessed (DOTS + sheet, latest wins), 262 cleared,
-- 19 assessed but not on the child list. E1 (after the new form's child columns, 13 Dec): 569 in
-- grades 5 to 8, 289 assessed, 141 cleared, 23 assessed but not on the child list;
-- 27 of 28 CCIs with a Chapter organiser (LMS blank).
with e2 as (
    select children_grades_5_to_8, children_assessed_aser, children_cleared_aser, children_assessed_not_on_list
    from {{ ref('prod_do_national_kpis') }}
),

e1 as (
    select children_grades_5_to_8, children_assessed_aser, children_cleared_aser, children_assessed_not_on_list
    from {{ ref('prod_cci_district_summary') }}
    where district = 'All districts'
),

cho as (
    select count(cho_name) as ccis_with_cho from {{ ref('prod_cci_chapter_summary') }}
)

select 'E2' as dashboard, e2.children_assessed_aser as assessed, e2.children_cleared_aser as cleared
from e2
where children_grades_5_to_8 <> 3061 or children_assessed_aser <> 420 or children_cleared_aser <> 262
   or children_assessed_not_on_list <> 19
union all
select 'E1', e1.children_assessed_aser, e1.children_cleared_aser
from e1
where children_grades_5_to_8 <> 569 or children_assessed_aser <> 289 or children_cleared_aser <> 141
   or children_assessed_not_on_list <> 23
union all
select 'E1 organisers', ccis_with_cho, null
from cho
where ccis_with_cho <> 27
