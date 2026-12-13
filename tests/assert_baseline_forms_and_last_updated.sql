-- The "Last updated" tables have their fixed rows: 2 on the E2 dashboard (DOTS, Bubble), 1 on the
-- E1 dashboard (Platform Commons). (The forms-submitted check retired with the three-form baseline,
-- DO spec §4 rulings, 13 Dec: ASER only.)
select 'prod_do_last_updated_display rows' as failed_check
from (select count(*) n from {{ ref('prod_do_last_updated_display') }}) c where n <> 2
union all
select 'prod_cci_last_updated_display rows'
from (select count(*) n from {{ ref('prod_cci_last_updated_display') }}) c where n <> 1
