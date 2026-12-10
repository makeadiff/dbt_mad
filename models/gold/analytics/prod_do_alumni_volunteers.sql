{{ config(materialized='table') }}

-- Active volunteer rule (DO spec §3.0, signed 2026-12-10, narrowed to alumni only the same day):
-- a volunteer is left out of every E2 volunteer figure when their latest Platform Commons role is
-- Alumni. Everyone else stays, including users with no Platform Commons record, users inactive in
-- Platform Commons and users with no role. Downstream models anti-join to this list.
--
-- Why alumni only: that is the one case where the Session Ops tool itself deactivates a user and
-- removes their school mapping and class assignment, and those writes don't bump the timestamps
-- Dalgo's incremental sync watches, so sessionops_raw keeps them active (spec §6). Platform
-- Commons syncs separately, so this doesn't depend on that sync. The first version (keep only
-- users in prod_user_data) also dropped 4 volunteers the tool still shows assigned (380, 391, 190).
--
-- Flow: pc_raw.userRole -> stg_pc_user_role (latest role per user = rn 1, deleted rows already
-- filtered) -> this model. Reaches into bronze because no silver or mart model carries the latest
-- role per user.
--
-- Read by prod_do_mentoring_circles, prod_do_chapter_summary, prod_do_volunteer_session_dates and
-- prod_do_volunteer_consistency. Not read by Dalgo. Not covered: a still-active volunteer whose
-- worknode moved (waits on the Session Ops fix, §6).
--
-- Grain: one row per volunteer_id (Platform Commons user ID = Session Ops volunteer_id).

select distinct user_id as volunteer_id
from {{ ref('stg_pc_user_role') }}
where rn = 1
  and role_code = 'role.mad.alumni'
  and not coalesce(is_deleted, false)
