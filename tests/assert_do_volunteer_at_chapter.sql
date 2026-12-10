{{ config(severity='warn') }}

-- Volunteer at a chapter (DO spec §3.0, signed 2026-12-10 evening): mapped = active Session Ops
-- users on the school's worknode plus everyone on a live circle there, minus alumni. On the
-- 2026-12-10 snapshot mapped rose from the school_volunteer count at 370 (13 -> 18, +5),
-- 531 (2 -> 6, +4) and 571 (15 -> 17, +2). Warn, never error: live data moves. A warning means
-- re-check the chapter's Volunteers tab in the tool.
with expected (chapter_id, volunteers_in_chapter) as (
    values ('370', 18), ('531', 6), ('571', 17)
)
select e.chapter_id, e.volunteers_in_chapter as expected, s.volunteers_in_chapter
from expected e
left join {{ ref('prod_do_chapter_summary') }} s on e.chapter_id = s.chapter_id
where s.chapter_id is null or s.volunteers_in_chapter <> e.volunteers_in_chapter
