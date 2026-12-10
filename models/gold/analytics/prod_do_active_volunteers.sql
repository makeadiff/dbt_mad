{{ config(materialized='table') }}

-- Active volunteer rule (DO spec §3.0, signed 2026-12-10): a volunteer counts on any E2 volunteer
-- figure only if their user ID is in prod_user_data, the Platform Commons feed the Session Ops
-- tool syncs its users from (an allowed role, not Alumni, and active in Platform Commons).
--
-- Why: when Platform Commons marks a volunteer as alumni, the tool deactivates them and removes
-- their school mapping and class assignment, but those writes don't bump the timestamps Dalgo's
-- incremental sync watches, so sessionops_raw keeps them active (spec §6). This uses our own copy
-- of the tool's source of truth instead of that sync.
--
-- Flow: int_pc_user_data → prod_user_data (gold/external_apps) → this model. Read from
-- prod_user_data on purpose (the spec names it), so the rule and the Session Ops user list
-- can't drift apart. Casts the text user_id to bigint to join Session Ops volunteer_id.
--
-- Read by prod_do_mentoring_circles, prod_do_chapter_summary, prod_do_volunteer_session_dates and
-- prod_do_volunteer_consistency. Not read by Dalgo. Not covered: a still-active volunteer whose
-- worknode moved (waits on the Session Ops fix, §6).
--
-- Grain: one row per volunteer_id.

select distinct user_id::bigint as volunteer_id
from {{ ref('prod_user_data') }}
where user_id ~ '^[0-9]+$'
