{{ config(materialized='table') }}

-- DO dashboard (E2): who counts as a volunteer at a chapter (spec §3.0 "Volunteer at a chapter",
-- signed 2026-12-10 evening, Option A: follow the tool). Base for "Volunteers mapped to a chapter"
-- and "Volunteers mapped but not assigned to a mentoring circle" in prod_do_chapter_summary. Not read
-- by Dalgo.
--
-- A volunteer is at a chapter when either:
--   on worknode: an active Session Ops user (int_bubble__user.is_active) whose worknode_id is one of
--     the school's worknodes (stg_bubble__partner_worknode). Any role counts (CHO, Fellow, Project
--     Lead, Academic Support...), as the tool's Volunteers tab lists them.
--   on circle: an active slot_class_section_volunteer on a live circle there
--     (prod_do_mentoring_circles), the same set as "assigned to a class section".
-- minus alumni (prod_do_alumni_volunteers, the alumni-only rule). @yopmail.com test logins are left
-- out of the worknode half, as before; someone placed on a circle always counts, as before.
--
-- Replaces school_volunteer as the source (it missed 32 people on a school's worknode with no
-- school mapping, mostly CHOs and Academic Support). Worknode moves reach the warehouse only after
-- the Session Ops timestamp fix or backfill (spec §6), so this can lag the tool until then.
--
-- Grain: one row per (chapter_id, volunteer_id). A volunteer on a circle at a school other than
-- their worknode's counts at both.

with worknode_users as (
    select pw.partner_id::text as chapter_id, u.volunteer_id
    from {{ ref('int_bubble__user') }} u
    join {{ ref('stg_bubble__partner_worknode') }} pw
        on u.worknode_id = pw.worknode_id
    where u.is_active
      and coalesce(u.user_login, '') not ilike '%@yopmail.com'
),

circle_volunteers as (
    select c.chapter_id::text as chapter_id, v.volunteer_id
    from {{ ref('prod_do_mentoring_circles') }} c
    join {{ ref('int_bubble__slot_class_section') }} scs
        on c.slot_id = scs.slot_id
       and c.class_section_id = scs.class_section_id
       and scs.is_active and not scs.is_removed
    join {{ ref('int_bubble__slot_class_section_volunteer') }} v
        on scs.slot_class_section_id = v.slot_class_section_id
       and v.is_active and not v.is_removed
),

combined as (
    select chapter_id, volunteer_id, true as is_on_worknode, false as is_on_circle from worknode_users
    union all
    select chapter_id, volunteer_id, false, true from circle_volunteers
)

select
    chapter_id,
    volunteer_id,
    bool_or(is_on_worknode) as is_on_worknode,
    bool_or(is_on_circle) as is_on_circle
from combined c
where not exists (
    select 1 from {{ ref('prod_do_alumni_volunteers') }} al
    where al.volunteer_id::text = c.volunteer_id::text
)
group by 1, 2
