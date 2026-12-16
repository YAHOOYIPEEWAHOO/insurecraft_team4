with policyh as (
    select * from {{ source('insurecraft_raw', 'raw_policyholders') }} --remove duplicates
),
standardised as (
    
    select
        case lower({{ tidy('product') }})
            when 'contents' then 'Contents'
            when 'buildings' then 'Buildings'
            when 'buildings & contents' then 'Buildings & Contents'
        end as product,
        policy_id,
        {{ normalise_postcode('postcode') }} as postcode,
        row_number() over (partition by policy_id order by start_date) as _source_row
    from policyh
)
select 
    policy_id,
    product,
    postcode
from standardised
where _source_row::int = 1
