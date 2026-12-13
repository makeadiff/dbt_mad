{{ config(severity='warn') }}
-- DO spec §4 "E1 schema refreshed": every E1 baseline sheet row carries a child, as a student name
-- (old form), a picked "Name (ID)", or "Child not on this list" with a typed name. A row here counts
-- as no one: usually the form gained a column the Dalgo stream hasn't picked up (refresh its schema).
with r as (
    select
        s.student_name,
        s.child_name_not_on_list,
        (
            select count(*)
            from jsonb_each_text(to_jsonb(s)) e
            where e.key like 'Child_name__Child_ID__%' and nullif(trim(e.value), '') is not null
        ) as picks
    from {{ ref('stg_google_sheets__baseline_responses') }} s
)

select count(*) as rows_with_no_child
from r
where student_name is null and picks = 0
having count(*) > 0
