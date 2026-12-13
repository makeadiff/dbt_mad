{{ config(materialized='table') }}

-- Why: the E2 ASER baseline sheet spreads the child across 61 per-school dropdown columns, names the
-- school in free text and carries names. The E2 Baseline tab counts children per chapter by child ID,
-- so this model finds the one filled dropdown, pulls the ID out of it, resolves the school to a
-- chapter, and drops the names.
-- Flow: stg_e2_aser_baseline__form_responses_1 + int_google_sheet__chapter_mapping
--       -> int_google_sheet__e2_aser_baseline -> prod_do_baseline_chapters
-- Downstream gets: one row per assessment with chapter_id, child_id (or, for a child picked as
-- "Child not on this list", an md5 of the typed name so gold can match it to a child on the list),
-- grade, submitted_at and whether the child cleared ASER. No names.
--
-- Child: the filled "Child name (Child ID)" dropdown, value "Name (ID)"; child_id is the trailing
-- number. "Child not on this list" leaves child_id null and sets is_not_on_list; child_name_key is then
-- md5 of the typed full name, lower-cased with spaces collapsed (DO spec §4 ruling 4, Akshay 13 Dec:
-- gold matches it to an active child of the same chapter by exact full name, and counts the rest
-- apart as "assessed, not on the child list").
-- Chapter: "Name of the school/CCI" is "<chapter name>, <city>"; matched to the active E2 chapter
-- whose name it starts with (followed by a comma), longest name first ("Nagsen Vidyalaya 2" before
-- "Nagsen Vidyalaya"). Unmatched schools keep chapter_id null and are reported by the test
-- assert_e2_aser_schools_mapped.
-- Cleared ASER: "Yes" to "Did the child clear all the levels of the ASER Baseline?".
--
-- Grain: one row per sheet response.

with responses as (
    select
        r.*,
        (
            select nullif(trim(e.value), '')
            from jsonb_each_text(to_jsonb(r)) e
            where e.key like 'Child_name__Child_ID__%'
              and nullif(trim(e.value), '') is not null
            limit 1
        ) as child_pick
    from {{ ref('stg_e2_aser_baseline__form_responses_1') }} r
),

chapters as (
    select chapter_id::text as chapter_id, trim(chapter_name) as chapter_name
    from {{ ref('int_google_sheet__chapter_mapping') }}
    where engine = 'E2'
      and chapter_status = 'Active'
      and chapter_id is not null
)

select
    md5(r."_airbyte_raw_id")                                                as response_key,
    (
        select c.chapter_id
        from chapters c
        where lower(r.school_name) like lower(c.chapter_name) || ',%'
        order by length(c.chapter_name) desc
        limit 1
    )                                                                       as chapter_id,
    r.submitted_at,
    (regexp_match(r.child_pick, '\(\s*(\d+)\s*\)\s*$'))[1]::bigint         as child_id,
    r.child_pick ilike 'child not on this list%'                            as is_not_on_list,
    case when r.child_pick ilike 'child not on this list%' and r.child_name_not_on_list is not null
         then md5(lower(regexp_replace(r.child_name_not_on_list, '\s+', ' ', 'g')))
    end                                                                     as child_name_key,
    r.student_grade,
    substring(r.student_grade from '([0-9]+)')::int                         as grade,
    lower(r.aser_cleared_answer) = 'yes'                                    as cleared_aser
from responses r
