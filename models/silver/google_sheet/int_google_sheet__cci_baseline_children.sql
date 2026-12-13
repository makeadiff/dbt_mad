{{ config(materialized='table') }}

-- Why: the E1 baseline sheet is one row per form, keyed by free-text chapter and child names, with
-- no usable child ID (E1 spec §3.7). The CCI Baseline tab counts children per CCI, so this model
-- resolves each form to a CCI and collapses repeat forms for the same child, and drops the names.
-- Flow: stg_google_sheets__baseline_responses + seed_cci_baseline_chapter_name
--       -> int_google_sheet__cci_baseline_children
-- Downstream gets: one row per child per CCI with how many forms they have and whether they cleared
-- ASER, with no names (B1: only counts leave the raw layer).
--
-- Chapter (B2): the form's Chapter Name, trimmed; when it is "Chapter not listed above", the
-- free-text "enter the chapter name" answer instead (on 12 Nov, 3 rows, all Netaji Dehradun). The
-- free-text answer is ignored on rows with a listed chapter (it holds notes such as "DBU", "NA").
-- Mapped through the seed by exact trimmed spelling; seed rows with a blank school_id are School or
-- Community chapters (out of scope). Spellings in neither group are dropped here and reported by
-- the test assert_cci_baseline_chapter_names_mapped.
--
-- Child (B3): distinct (CCI, lower-trimmed student name, grade). The key is an md5 of name and
-- grade so the name itself never leaves staging. Rows with neither a name nor a picked child are dropped.
-- Cleared ASER (B4; DO spec §4 ruling 1, Akshay 13 Dec): "Yes" to "Did the child clear all the
-- levels of the ASER Baseline?" on the child's latest form (latest entry wins, as on E2).
-- Student ID (on the sheet since Nov; 108 of 335 rows on 13 Dec): the child's numeric Student ID,
-- when one is given. prod_cci_baseline_chapters keys the child on it when it is an active child of
-- the same CCI, so two spellings of one child with the same ID count once.
--
-- New form (schema refresh of 13 Dec, DO spec §4 "E1 schema refreshed"): the child comes from the
-- filled per-CCI "Child name (Child ID)" dropdown. "Name (ID)" keys the child on that ID (child_key
-- md5('id|' || ID); student_id = the ID). "Child not on this list" keys on the typed full name and
-- grade, as name rows always have, sets is_not_on_list, and carries child_name_key (md5 of the name,
-- lower-cased, spaces collapsed) so prod_cci_baseline_chapters can match it to an active child of the
-- CCI by exact full name (DO spec §4 ruling 4, as on E2). Old-form rows are unchanged.
--
-- Grain: one row per (school_id, child_key).

with picked as (
    select
        r.*,
        (
            select nullif(trim(e.value), '')
            from jsonb_each_text(to_jsonb(r)) e
            where e.key like 'Child_name__Child_ID__%'
              and nullif(trim(e.value), '') is not null
            limit 1
        ) as child_pick
    from {{ ref('stg_google_sheets__baseline_responses') }} r
),

unpacked as (
    select
        p.*,
        (regexp_match(p.child_pick, '\(\s*(\d+)\s*\)\s*$'))[1]::bigint     as picked_id,
        coalesce(p.child_pick ilike 'child not on this list%', false)       as is_not_on_list,
        coalesce(
            p.student_name,
            case when p.child_pick ilike 'child not on this list%' then p.child_name_not_on_list end
        )                                                                   as child_name
    from picked p
),

forms as (
    select
        case when trim(chapter_name_raw) = 'Chapter not listed above'
             then chapter_name_other
             else nullif(trim(chapter_name_raw), '')
        end                                                         as sheet_chapter_name,
        case when picked_id is not null
             then md5('id|' || picked_id::text)
             else md5(lower(trim(child_name)) || '|' || coalesce(student_grade, ''))
        end                                                         as child_key,
        is_not_on_list,
        case when is_not_on_list
             then md5(lower(regexp_replace(trim(child_name), '\s+', ' ', 'g')))
        end                                                         as child_name_key,
        student_grade,
        coalesce(picked_id, student_id)                             as student_id,
        submitted_at,
        aser_cleared_answer
    from unpacked
    where picked_id is not null or child_name is not null
),

mapped as (
    select
        s.school_id::text as school_id,
        f.child_key,
        f.is_not_on_list,
        f.child_name_key,
        f.student_grade,
        f.student_id,
        f.submitted_at,
        f.aser_cleared_answer
    from forms f
    join {{ ref('seed_cci_baseline_chapter_name') }} s
        on f.sheet_chapter_name = trim(s.sheet_chapter_name)
    where s.school_id is not null
)

select
    school_id,
    child_key,
    max(student_grade)                                   as student_grade,
    max(student_id)                                      as student_id,
    bool_or(is_not_on_list)                              as is_not_on_list,
    max(child_name_key)                                  as child_name_key,
    max(submitted_at)                                    as last_submitted_at,
    count(*)                                             as forms_submitted,
    (array_agg(lower(aser_cleared_answer) = 'yes' order by submitted_at desc nulls last))[1]
                                                         as cleared_aser
from mapped
group by 1, 2
