{{ config(severity='warn') }}

-- Active-volunteer rule (DO spec §3.0, signed 2026-12-10, narrowed to alumni only): volunteer
-- figures leave out users whose latest Platform Commons role is Alumni. Yugantar 596 = 17 mapped to the chapter (was 19; the Session Ops tool shows 17,
-- alumni 1044086 and 1022979 drop), 16 assigned to a class section, 1 mapped but not assigned.
-- Warn, never error: live data moves. A warning means re-check 596 in the tool.
select chapter_id, volunteers_in_chapter, volunteers_allocated, volunteers_not_allocated
from {{ ref('prod_do_chapter_summary') }}
where chapter_id = '596'
  and (volunteers_in_chapter <> 17 or volunteers_allocated <> 16 or volunteers_not_allocated <> 1)
union all
select '596', null, null, null
where not exists (select 1 from {{ ref('prod_do_chapter_summary') }} where chapter_id = '596')
