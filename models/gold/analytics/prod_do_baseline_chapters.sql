{{ config(materialized='table') }}

-- DO dashboard (E2), Metric 4: baseline, ASER only (DO spec §4 "E2 ASER baseline sheet synced",
-- rulings 1-4, Akshay 13 Dec; replaces the three-form "baseline complete" of §3.4). One row per
-- chapter, every chapter in prod_do_chapter_summary. The same measures, under the same names, as
-- the CCI dashboard's prod_cci_baseline_chapters.
--
-- Sources (ruling 1): DOTS plus the E2 ASER sheet.
--   DOTS: the numeracy form's "Did the child clear all the levels of the ASER Baseline?" answer,
--   on published forms (B3) whose round is baseline or blank (B2), submitted in AY 2026-27.
--   Sheet: int_google_sheet__e2_aser_baseline, one row per assessment.
-- A child in both, or assessed twice, counts once, with the latest entry's result (by DOTS created
-- date / sheet timestamp).
--
-- Base: active children (prod_do_active_children) in grades 5 to 8, from the class of their
-- 2026-27 enrolment ("5th" ... "8th"), as on the CCI dashboard. On 13 Dec every E2 active child was
-- in grades 5 to 8 (3,101), so the base equals active children today.
-- Children assessed for ASER: base children with an ASER result. A sheet "Child not on this list"
-- (ruling 4) counts as the active child of the same chapter whose full name matches exactly (only
-- when exactly one child has that name); the rest count apart, as children_assessed_not_on_list
-- (distinct typed names per chapter), and stay out of every % and total (they are not in the base).
-- Sheet or DOTS child IDs that aren't active children drop out (6 on 13 Dec).
-- % of children assessed = assessed / base. % who cleared ASER = cleared / assessed.
--
-- Reaches into silver (int_dots__*, int_google_sheet__*, int_bubble__*): no mart carries the
-- baseline sources, as before this change.
-- Grain: one row per chapter_id.

with school_years as (
    select say.school_academic_year_id
    from {{ ref('int_bubble__school_academic_year') }} say
    join {{ ref('int_bubble__academic_year') }} ay
        on say.academic_year_id = ay.academic_year_id
    where ay.label = '2026-2027'
),

child_grade as (
    select cc.child_id, max(substring(cl.class_name from '^([0-9]+)')::int) as grade
    from {{ ref('int_bubble__child_class') }} cc
    join {{ ref('int_bubble__school_class') }} sc
        on cc.school_class_id = sc.school_class_id
    join school_years sy
        on sc.school_academic_year_id = sy.school_academic_year_id
    join {{ ref('int_bubble__class') }} cl
        on sc.class_id = cl.class_id
    where not cc.is_removed
      and not sc.is_removed
    group by 1
),

base as (
    select ac.chapter_id, ac.child_id::bigint as child_id
    from {{ ref('prod_do_active_children') }} ac
    join child_grade g on ac.child_id = g.child_id
    where g.grade between 5 and 8
),

active_names as (
    select
        ac.chapter_id,
        ac.child_id::bigint as child_id,
        md5(lower(regexp_replace(trim(concat_ws(' ', nullif(trim(c.first_name), ''), nullif(trim(c.last_name), ''))), '\s+', ' ', 'g')))
            as child_name_key
    from {{ ref('prod_do_active_children') }} ac
    join {{ ref('int_bubble__children') }} c
        on ac.child_id = c.child_id
),

unique_names as (
    select chapter_id, child_name_key, min(child_id) as child_id
    from active_names
    group by 1, 2
    having count(*) = 1
),

sheet as (
    select
        s.chapter_id,
        coalesce(s.child_id, n.child_id) as child_id,
        s.is_not_on_list,
        s.child_name_key,
        s.submitted_at as assessed_at,
        s.cleared_aser
    from {{ ref('int_google_sheet__e2_aser_baseline') }} s
    left join unique_names n
        on s.is_not_on_list
       and s.chapter_id = n.chapter_id
       and s.child_name_key = n.child_name_key
),

dots as (
    select
        s.child_id::bigint as child_id,
        s.created_date as assessed_at,
        a.answer_value = 'yes' as cleared_aser
    from {{ ref('int_dots__baseline_submissions') }} s
    join {{ ref('int_dots__baseline_answers') }} a
        on a.form = s.form
       and a.record_id = s.record_id
       and a.field_key = 'didTheChildClearAllTheLevelsOfTheAserBas'
    where s.form = 'numeracy'
      and s.is_published
      and coalesce(s.assessment_round, 'baseline') = 'baseline'
      and s.created_date >= date '2026-04-01'
      and s.child_id is not null
      and a.answer_value in ('yes', 'no')
),

results as (
    select child_id, assessed_at, cleared_aser from sheet where child_id is not null
    union all
    select child_id, assessed_at, cleared_aser from dots
),

latest as (
    select distinct on (child_id) child_id, cleared_aser
    from results
    order by child_id, assessed_at desc nulls last
),

by_chapter as (
    select
        b.chapter_id,
        count(*)                                        as children_grades_5_to_8,
        count(l.child_id)                               as children_assessed_aser,
        count(*) filter (where l.cleared_aser)          as children_cleared_aser
    from base b
    left join latest l on b.child_id = l.child_id
    group by 1
),

not_on_list as (
    select chapter_id, count(distinct child_name_key) as children_assessed_not_on_list
    from sheet
    where is_not_on_list and child_id is null and chapter_id is not null
    group by 1
)

select
    s.engine,
    s.chapter_id,
    s.chapter_name,
    s.city,
    s.co_name,
    s.cho_name,
    s.district,
    s.do_name,
    s.active_children,
    coalesce(b.children_grades_5_to_8, 0)                       as children_grades_5_to_8,
    coalesce(b.children_assessed_aser, 0)                       as children_assessed_aser,
    coalesce(b.children_grades_5_to_8, 0) - coalesce(b.children_assessed_aser, 0)
                                                                as children_not_assessed_aser,
    round(100.0 * b.children_assessed_aser / nullif(b.children_grades_5_to_8, 0), 1)
                                                                as pct_children_assessed_aser,
    coalesce(b.children_cleared_aser, 0)                        as children_cleared_aser,
    round(100.0 * b.children_cleared_aser / nullif(b.children_assessed_aser, 0), 1)
                                                                as pct_cleared_aser,
    coalesce(n.children_assessed_not_on_list, 0)                as children_assessed_not_on_list
from {{ ref('prod_do_chapter_summary') }} s
left join by_chapter b on s.chapter_id = b.chapter_id
left join not_on_list n on s.chapter_id = n.chapter_id
