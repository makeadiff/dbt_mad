{{ config(severity='warn') }}
-- DO spec §4 (E2 ASER baseline sheet): every "Name of the school/CCI" on the sheet resolves to an
-- active E2 chapter in int_google_sheet__e2_aser_baseline. A row here is a school whose assessments
-- are not counted: fix the chapter name on the mapping sheet or the form, never by guessing. Warn so
-- a new school doesn't block the build.
select count(*) as assessments
from {{ ref('int_google_sheet__e2_aser_baseline') }}
where chapter_id is null
having count(*) > 0
