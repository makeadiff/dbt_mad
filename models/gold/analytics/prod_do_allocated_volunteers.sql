{{ config(materialized='table') }}

-- DO dashboard (E2): volunteers allocated to a mentoring circle today, one row per chapter x
-- volunteer. The one definition behind "Volunteers assigned to a mentoring circle" (Recruitment,
-- prod_do_chapter_summary.volunteers_allocated) and, from R4 (DO spec §9, 2026-12-13), the
-- consistency base (prod_do_volunteer_sessions, prod_do_volunteer_consistency), so the two counts
-- match. Allocated: an active, not removed volunteer on an active, not removed slot-class-section
-- of a mentoring circle (prod_do_mentoring_circles). Alumni left out (spec §3.0).
--
-- Grain: one row per (chapter_id, volunteer_id).

select distinct c.chapter_id, v.volunteer_id
from {{ ref('prod_do_mentoring_circles') }} c
join {{ ref('int_bubble__slot_class_section') }} scs
    on c.slot_id = scs.slot_id
   and c.class_section_id = scs.class_section_id
   and scs.is_active and not scs.is_removed
join {{ ref('int_bubble__slot_class_section_volunteer') }} v
    on scs.slot_class_section_id = v.slot_class_section_id
   and v.is_active and not v.is_removed
where not exists (
    select 1 from {{ ref('prod_do_alumni_volunteers') }} al
    where al.volunteer_id::text = v.volunteer_id::text
)
