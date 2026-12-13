{{ config(severity='warn') }}

-- Circles come from Platform Commons' class ops feed (DO spec §9, 2026-12-13). Checkpoint: PSG
-- Sarvajana (29259) has 9 mentoring circles, 7 with a volunteer, as Platform Commons shows. Warn,
-- never error: live assignments move. Raw worknodeSlotShift alone gave 2 circles.
select chapter_id, mentoring_circles, mentoring_circles - circles_no_volunteer as circles_with_volunteer
from {{ ref('prod_cci_chapter_summary') }}
where chapter_id = '29259'
  and (mentoring_circles <> 9 or mentoring_circles - circles_no_volunteer <> 7)
