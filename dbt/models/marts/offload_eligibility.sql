{{
  config(
    materialized='table',
    on_table_exists='replace',
    schema='hotspots',
    tags=['1h'],
    properties={
      'format': "'PARQUET'",
      'sorted_by': "ARRAY['hotspot_pubkey']"
    }
  )
}}

-- Current carrier offload eligibility: one row per asserted wifi hotspot, its
-- latest row in `offload_eligibility_history`.
--
-- A CURRENT-STATE TABLE, REBUILT EACH RUN. It is a snapshot to look things up
-- in, not a stream: every run replaces it in one Iceberg commit. Follow
-- `offload_eligibility_history` for changes.

with hotspots as (

    select pub_key as hotspot_pubkey
    from (
        select
            pub_key,
            asserted_hex,
            device_type,
            row_number() over (
                partition by pub_key
                order by valid_from desc, block desc, file_ts desc, record_index desc
            ) as recency_rank
        from {{ ref('mobile_hotspot_assertions') }}
    )
    where
        recency_rank = 1
        and asserted_hex is not null
        and device_type in ('WIFI_INDOOR', 'WIFI_OUTDOOR')

),

latest_status as (

    select *
    from (
        select
            *,
            row_number() over (partition by hotspot_pubkey order by changed_at desc) as recency_rank
        from {{ ref('offload_eligibility_history') }}
    )
    where recency_rank = 1

)

select
    h.hotspot_pubkey,
    s.eligible,
    s.reasons,
    s.changed_at as since,
    -- The history row's other context is as of `since`; only the low run's
    -- start is still true now, and only while location is failing.
    case when contains(s.reasons, 'location') then s.location_low_since end as location_low_since
from hotspots as h
inner join latest_status as s
    on h.hotspot_pubkey = s.hotspot_pubkey
