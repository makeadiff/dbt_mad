-- Consistent volunteers can't exceed volunteers with sessions planned, and taken sessions can't
-- exceed planned ones. Volunteers with sessions planned are a subset of the allocated base (R4).
select chapter_id, period_type, period_start
from {{ ref('prod_do_volunteer_consistency') }}
where volunteers_consistent > volunteers_with_planned_sessions
   or sessions_taken > planned_sessions
   or volunteers_with_planned_sessions > volunteers_allocated  -- R4: base = allocated today
