-- Baseline, ASER only (DO spec §4 rulings, 13 Dec): per chapter, on every district row (All districts
-- included) and on the national row, cleared <= assessed <= base, and assessed + not yet assessed =
-- base. The base (grades 5 to 8) is never more than active children, and active children match
-- prod_do_chapter_summary, so the Baseline tab and the other tabs show the same children. The
-- district and national rows equal the sum of the chapters.
with chapters as (
    select 'chapter ' || b.chapter_id as row_name, b.active_children, s.active_children as summary_children,
        children_grades_5_to_8, children_assessed_aser, children_not_assessed_aser, children_cleared_aser
    from {{ ref('prod_do_baseline_chapters') }} b
    join {{ ref('prod_do_chapter_summary') }} s on b.chapter_id = s.chapter_id
),

districts as (
    select 'district ' || district, active_children, active_children,
        children_grades_5_to_8, children_assessed_aser, children_not_assessed_aser, children_cleared_aser
    from {{ ref('prod_do_district_summary') }}
),

national as (
    select 'national', active_children, active_children,
        children_grades_5_to_8, children_assessed_aser, children_not_assessed_aser, children_cleared_aser
    from {{ ref('prod_do_national_kpis') }}
),

all_rows as (
    select * from chapters
    union all select * from districts
    union all select * from national
),

sums as (
    select sum(children_assessed_aser) as assessed, sum(children_cleared_aser) as cleared,
        sum(children_assessed_not_on_list) as not_on_list
    from {{ ref('prod_do_baseline_chapters') }}
)

select row_name, 'shape' as failed_check
from all_rows
where children_cleared_aser > children_assessed_aser
   or children_assessed_aser > children_grades_5_to_8
   or children_assessed_aser + children_not_assessed_aser <> children_grades_5_to_8
   or children_grades_5_to_8 > active_children
   or active_children <> summary_children
union all
select 'All districts', 'sum of chapters'
from {{ ref('prod_do_district_summary') }} d, sums c
where d.district = 'All districts'
  and (d.children_assessed_aser <> c.assessed or d.children_cleared_aser <> c.cleared
       or d.children_assessed_not_on_list <> c.not_on_list)
union all
select 'national', 'sum of chapters'
from {{ ref('prod_do_national_kpis') }} n, sums c
where n.children_assessed_aser <> c.assessed or n.children_cleared_aser <> c.cleared
