-- CCI baseline, ASER only (DO spec §4 rulings, 13 Dec): cleared ASER is never more than children
-- assessed. The district rows (All districts included) and the national row equal the sum of the
-- CCIs, and active children match prod_cci_chapter_summary, so the Baseline tab and the other tabs
-- show the same children.
with chapters as (
    select
        sum(children_assessed_aser)     as assessed,
        sum(children_cleared_aser)      as cleared
    from {{ ref('prod_cci_baseline_chapters') }}
),

checks as (
    select 'chapter ' || b.chapter_id as row_name
    from {{ ref('prod_cci_baseline_chapters') }} b
    join {{ ref('prod_cci_chapter_summary') }} s on b.chapter_id = s.chapter_id
    where b.active_children <> s.active_children
       or b.children_cleared_aser > b.children_assessed_aser
       or b.children_grades_5_to_8 > b.active_children

    union all
    select 'district sum'
    from {{ ref('prod_cci_district_summary') }} d, chapters c
    where d.district <> 'All districts'
    having sum(d.children_assessed_aser) <> max(c.assessed)
        or sum(d.children_cleared_aser) <> max(c.cleared)

    union all
    select 'All districts'
    from {{ ref('prod_cci_district_summary') }} d, chapters c
    where d.district = 'All districts'
      and (d.children_assessed_aser <> c.assessed
        or d.children_cleared_aser <> c.cleared)

    union all
    select 'national'
    from {{ ref('prod_cci_national_display') }} n, chapters c
    where n."Children assessed for ASER" <> c.assessed
       or n."Children who cleared ASER" <> c.cleared
)

select * from checks
