-- R1 (DO spec §9, 2026-12-13): "no volunteer" counts are inclusive of circles with no slot. Per
-- chapter, on both dashboards: the "no volunteer" bucket <= inclusive <= bucket + no slot. On School
-- a circle with no slot has no volunteer, so inclusive = bucket + no slot exactly.
select 'cci ' || chapter_id as row_name
from {{ ref('prod_cci_chapter_summary') }}
where children_in_circle_without_volunteer < children_in_circle_no_volunteer
   or children_in_circle_without_volunteer > children_in_circle_no_volunteer + children_in_circle_no_slot

union all

select 'do ' || chapter_id
from {{ ref('prod_do_chapter_summary') }}
where children_in_circle_without_volunteer <> children_in_circle_no_volunteer + children_in_circle_no_slot
   or mentoring_circles_without_volunteer <> mentoring_circles_0_volunteers + mentoring_circles_no_slot
