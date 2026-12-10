{{ config(severity='warn') }}

-- Removed class assignments end on deleted_at, not modified_date (SM-1302, DO spec §8, 2026-12-10).
-- The 2026-12-10 backfill moved modified_date to that day on 1,503 removed slot_class_section_volunteer
-- rows. Example: Sanjeevani Singh 2444749, 509 6th B (scs 1315), removed 2026-10-25, had planned
-- sessions at 509 up to 2026-12-05. Fails if any planned date at 509 lands after the removal.
select volunteer_id, chapter_id, slot_class_section_id, session_date
from {{ ref('prod_do_volunteer_session_dates') }}
where volunteer_id::text = '2444749'
  and chapter_id::text = '509'
  and session_date > '2026-10-25'
