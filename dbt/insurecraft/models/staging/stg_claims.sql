-- Valid claims: rebuild clean_claims() from week 3 in SQL. The peril mapping is done for you.
with source as (
    select distinct * from {{ source('insurecraft_raw', 'raw_claims') }}   -- removes exact duplicate rows
),

standardised as (
    select
        claim_id,
        policy_id,
        loss_date::date      as loss_date,
        reported_date::date  as reported_date,
        closed_date::date    as closed_date,
        case lower({{ tidy('peril') }})
            when 'escape of water'   then 'Escape of water'
            when 'storm'             then 'Storm'
            when 'flood'             then 'Flood'
            when 'theft'             then 'Theft'
            when 'fire'              then 'Fire'
            when 'accidental damage' then 'Accidental damage'
            when 'subsidence'        then 'Subsidence'
        end as peril,
        claim_type,
        case lower({{ tidy('status') }})
            when 'Open'     then 'open'
            when 'Settled'  then 'settled'
            when 'Declined' then 'declined'
            when 'Closed'   then 'clsd'
            when 'Reopened' then 'reopened'
        end as status,
        description
    from source
)

-- TODO: keep only valid claims (same rules as week 3), then keep one row per claim_id
select * from standardised
where peril is not null && loss_date is not null && reported_date is not null
group by claim_id;