{{ config(materialized='table') }}

-- CCI dashboard (E1): every mentoring circle for AY 2026-27, one row per slot shift. Shared base for
-- prod_cci_chapter_summary (Metrics 1 and 2) and prod_cci_weekly_sessions, so the circle rule lives
-- in one place. Not read by Dalgo.
--
-- Circle (DO spec §9, 2026-12-13): a 2026-27 slot shift (one section x one subject) on a section that
-- has active children (prod_cci_active_children), taken from Platform Commons' "Class ops master
-- data" (stg_pc_reporting__class_ops_master_data, academic year 2026-27) UNION active
-- LTLD_SCLEVEL_BATCH shifts in raw worknodeSlotShift. The feed is the main source: raw is missing
-- most 2026-27 shifts (PSG Sarvajana: feed 9, raw 2). Raw adds only shifts the feed lacks (on
-- 2026-12-13: 8816 and 8817 at Saraswati Anath, which also have no slot day).
-- Volunteer: from the feed (one row per volunteer, VolunteerId = owner_user_id); for a shift the feed
-- doesn't carry, the active entries in raw's shift user list. Distinct per circle. The feed is
-- the current assignment (shift 8903: raw still holds a replaced volunteer).
-- Started: at least one session held (prod_cci_session_dates) since 1 June 2026.
-- Weekly slot (E1 spec §7 L1): slot day and slot name from the feed, joined on the slot shift id.
-- One day per shift (checked). A circle with no feed row or a blank day has no weekly slot.
-- slot_dow is Postgres dow (0 = Sunday). The shift's own worknode_slot_id is NOT used: it holds the
-- school course id, not the slot (spec §6).
--
-- Grain: one row per worknode_slot_shift_id.

with sections as (
    select distinct chapter_id, sc_level_batch_id
    from {{ ref('prod_cci_active_children') }}
),

feed as (
    select
        worknode_slot_shift_id,
        section_id::bigint as sc_level_batch_id,
        nullif(trim(volunteer_id), '') as volunteer_user_id,  -- text, as raw owner_user_id
        nullif(trim(slot_day), '') as slot_day,
        nullif(trim(slot_name), '') as slot_name
    from {{ ref('stg_pc_reporting__class_ops_master_data') }}
    where academic_year = 'ACADEMIC_SESSION.2026-2027'
),

feed_shifts as (
    select
        worknode_slot_shift_id,
        max(sc_level_batch_id) as sc_level_batch_id,
        max(slot_day) as slot_day,
        max(slot_name) as slot_name
    from feed
    group by 1
),

raw_shifts as (
    select worknode_slot_shift_id, for_entity_id as sc_level_batch_id
    from {{ ref('stg_pc_worknode_slot_shift') }}
    where for_entity_type = 'LTLD_SCLEVEL_BATCH'
      and is_active
      and worknode_slot_shift_id not in (select worknode_slot_shift_id from feed_shifts)
),

all_shifts as (
    select worknode_slot_shift_id, sc_level_batch_id from feed_shifts
    union all
    select worknode_slot_shift_id, sc_level_batch_id from raw_shifts
),

shift_volunteer_pairs as (
    select worknode_slot_shift_id, volunteer_user_id
    from feed
    where volunteer_user_id is not null
    union
    select b.worknode_slot_shift_id, ul.owner_user_id
    from {{ ref('stg_pc_worknode_slot_shift_user_bridge') }} b
    join {{ ref('stg_pc_worknode_slot_shift_user_list') }} ul
        on b.slot_shift_user_id = ul.slot_shift_user_id
    join raw_shifts r
        on b.worknode_slot_shift_id = r.worknode_slot_shift_id
    where ul.is_active
),

shift_volunteers as (
    select
        worknode_slot_shift_id,
        count(distinct volunteer_user_id) as volunteers,
        array_agg(distinct volunteer_user_id) as volunteer_user_ids
    from shift_volunteer_pairs
    group by 1
),

held as (
    select
        worknode_slot_shift_id,
        count(*) as sessions_held,
        count(*) filter (where session_date >= date '2026-10-01') as sessions_held_since_1_oct
    from {{ ref('prod_cci_session_dates') }}
    group by 1
)

select
    s.chapter_id,
    s.sc_level_batch_id,
    sh.worknode_slot_shift_id,
    coalesce(v.volunteers, 0) as volunteers,
    v.volunteer_user_ids,
    coalesce(h.sessions_held, 0) > 0 as is_started,
    coalesce(h.sessions_held_since_1_oct, 0) as sessions_held_since_1_oct,
    fs.slot_day is not null as has_weekly_slot,
    fs.slot_day,
    fs.slot_name,
    case lower(fs.slot_day)
        when 'sunday' then 0 when 'monday' then 1 when 'tuesday' then 2 when 'wednesday' then 3
        when 'thursday' then 4 when 'friday' then 5 when 'saturday' then 6
    end as slot_dow
from all_shifts sh
join sections s
    on sh.sc_level_batch_id = s.sc_level_batch_id
left join feed_shifts fs
    on sh.worknode_slot_shift_id = fs.worknode_slot_shift_id
left join shift_volunteers v
    on sh.worknode_slot_shift_id = v.worknode_slot_shift_id
left join held h
    on sh.worknode_slot_shift_id = h.worknode_slot_shift_id
