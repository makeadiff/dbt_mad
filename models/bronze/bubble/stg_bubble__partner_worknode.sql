{{ config(materialized='table') }}

with source as (
    select * from {{ source('sessionops_raw', 'partner_worknode') }}
)
select
    "partner_worknode_id"::bigint as partner_worknode_id,
    "partner_id"::bigint as partner_id,
    "worknode_id"::bigint as worknode_id,
    "chapter_name" as chapter_name,
    "chapter_status" as chapter_status,
    "engine" as engine,
    "state" as state,
    "city_name" as city_name,
    "co_name" as co_name,
    "campaign_name" as campaign_name,
    "fundraiser_id" as fundraiser_id,
    "fundraiser_name" as fundraiser_name,
    "sourcing_campaign_code" as sourcing_campaign_code,
    "created_at"::date as created_date,
    "updated_at"::date as modified_date,
    "_airbyte_raw_id",
    "_airbyte_extracted_at"::timestamp as _airbyte_extracted_at,
    "_airbyte_meta",
    "_airbyte_generation_id"
from source
