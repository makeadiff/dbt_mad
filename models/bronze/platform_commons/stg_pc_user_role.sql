{{ config(materialized='table') }}

-- Platform Commons keeps user roles in two raw tables with the same id space: userRole and
-- userRoleId. Some roles exist only in userRoleId (e.g. 2446057 academic_support), so reading
-- userRole alone dropped those users from int_pc_user_data and Session Ops (SM-1294).
-- Shared ids are identical in both tables, so userRole wins and userRoleId adds only the ids
-- userRole lacks. userRoleId has no xModifiedTimestamp, so modified_datetime is null for those rows.

with user_role as (
    select
        id,
        "roleCode",
        "userId",
        "userRoleMapStatusId",
        "xModifiedTimestamp",
        "xIsDeleted"
    from {{ source('pc_raw', 'userRole') }}
),

user_role_id_only as (
    select
        id,
        "roleCode",
        "userId",
        "userRoleMapStatusId",
        null::timestamp as "xModifiedTimestamp",
        "xIsDeleted"
    from {{ source('pc_raw', 'userRoleId') }}
    where id not in (select id from {{ source('pc_raw', 'userRole') }})
),

source as (
    select * from user_role
    union all
    select * from user_role_id_only
)

select
    id::bigint as user_role_id,
    "roleCode"::text as role_code,
    "userId"::bigint as user_id,
    "userRoleMapStatusId"::bigint as user_role_map_status_id,
    "xModifiedTimestamp"::timestamp as modified_datetime,
    "xIsDeleted"::boolean as is_deleted,
    row_number() over (partition by "userId" order by id desc) as rn
from source
where "xIsDeleted" is false or "xIsDeleted" is null
