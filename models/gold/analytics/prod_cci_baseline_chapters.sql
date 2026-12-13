{{ config(materialized='table') }}

-- CCI dashboard (E1), Metric 4: baseline, ASER only (DO spec §4 "E2 ASER baseline sheet synced",
-- rulings 2-3, Akshay 13 Dec; E1 spec §3.7, B1-B5, grades 5 to 8 ruling of 2026-11-13). One row per
-- CCI, every CCI in prod_cci_chapter_summary (28), so a CCI with no forms on the sheet shows 0. The
-- same measures, under the same names, as the School dashboard's prod_do_baseline_chapters.
--
-- Base: active children in grades 5-8, from the section's level name on Platform Commons
-- (prod_cci_active_children.grade); a child counts once per CCI. Children with no grade on Platform
-- Commons drop out. Every other CCI metric keeps all active children (active_children, §3.0).
-- Children assessed for ASER: children on the E1 baseline sheet (now ASER only) whose Student Grade is
-- 5-8, via int_google_sheet__cci_baseline_children. A child is keyed on their Student ID when it is
-- an active child of the same CCI (82 of 108 rows with an ID on 13 Dec), otherwise on (CCI, name,
-- grade) as before (B3); a child under both counts once, with the latest form's result.
-- The sheet has no child ID on most rows, so assessed is not capped at the base (E1 §8 2026-11-13:
-- the numerator only counts grades 5-8 rows, so the % stays within reach of 100).
-- % of children assessed = assessed / base. % who cleared ASER = cleared / assessed (latest form).
-- children_not_assessed_aser = base - assessed, never below 0.
-- No "assessed, not on the child list" column here: the E1 sheet has no child list to pick from.
--
-- Reaches into silver (int_google_sheet__*): no mart carries the baseline sheet, as on School.
-- Grain: one row per chapter_id.

with active as (
    select distinct chapter_id, student_id::text as student_id
    from {{ ref('prod_cci_active_children') }}
),

sheet_children as (
    select
        c.school_id                                              as chapter_id,
        coalesce(a.student_id, c.child_key)                      as child,
        c.last_submitted_at,
        c.cleared_aser
    from {{ ref('int_google_sheet__cci_baseline_children') }} c
    left join active a
        on a.chapter_id = c.school_id
       and a.student_id = c.student_id::text
    where substring(c.student_grade from '([0-9]+)')::int between 5 and 8
),

children as (
    select distinct on (chapter_id, child) chapter_id, child, cleared_aser
    from sheet_children
    order by chapter_id, child, last_submitted_at desc nulls last
),

by_chapter as (
    select
        chapter_id,
        count(*)                                    as children_assessed_aser,
        count(*) filter (where cleared_aser)        as children_cleared_aser
    from children
    group by 1
),

grades_5_to_8 as (
    select chapter_id, count(distinct student_id) as children_grades_5_to_8
    from {{ ref('prod_cci_active_children') }}
    where grade between 5 and 8
    group by 1
)

select
    s.chapter_id,
    s.chapter_name,
    s.city,
    s.cho_name,
    s.district,
    s.do_name,
    s.active_children,
    coalesce(g.children_grades_5_to_8, 0)           as children_grades_5_to_8,
    coalesce(b.children_assessed_aser, 0)           as children_assessed_aser,
    greatest(coalesce(g.children_grades_5_to_8, 0) - coalesce(b.children_assessed_aser, 0), 0)
                                                    as children_not_assessed_aser,
    round(100.0 * coalesce(b.children_assessed_aser, 0) / nullif(g.children_grades_5_to_8, 0), 1)
                                                    as pct_children_assessed_aser,
    coalesce(b.children_cleared_aser, 0)            as children_cleared_aser,
    round(100.0 * b.children_cleared_aser / nullif(b.children_assessed_aser, 0), 1)
                                                    as pct_cleared_aser
from {{ ref('prod_cci_chapter_summary') }} s
left join by_chapter b on s.chapter_id = b.chapter_id
left join grades_5_to_8 g on s.chapter_id = g.chapter_id
