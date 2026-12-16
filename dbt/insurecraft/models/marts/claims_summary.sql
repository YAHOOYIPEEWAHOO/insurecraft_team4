WITH payment_summary AS (
    SELECT
        claim_id,
        SUM(amount) AS total_paid,
        COUNT(amount) AS payment_count

    FROM {{ ref('stg_claim_payments') }}

    GROUP BY claim_id

),
claims_with_details AS (

    SELECT
        c.claim_id,
        c.policy_id,
        p.product,
        c.claim_type,
        c.peril,
        pc.region,
        pc.local_authority,
        pc.latitude,
        pc.longitude,
        c.loss_date,
        c.reported_date,
        c.status,
        c.closed_date,

        COALESCE(ps.total_paid, 0) AS total_paid,
        COALESCE(ps.payment_count, 0) AS payment_count

    FROM {{ ref('stg_claims') }} AS c
    -- removes missing ids
    INNER JOIN {{ ref('stg_policyholders') }} AS p
        ON c.policy_id = p.policy_id
    -- keep claims without payment records
    LEFT JOIN payment_summary AS ps
        ON c.claim_id = ps.claim_id
    -- keeps claims without postcode information
    LEFT JOIN {{ ref('stg_postcodes') }} AS pc
        ON p.postcode = pc.postcode
    WHERE reported_date::date >= loss_date::date
)

SELECT

    claim_id,
    'PH-' || LEFT(ENCODE(SHA256(CONVERT_TO('{{ env_var("PSEUDONYM_SALT") }}' || policy_id::text,'UTF8')),'hex'),12) AS policy_ref,
    product,
    claim_type,
    peril,
    region,
    local_authority,
    latitude,
    longitude,
    loss_date,
    reported_date,
    reported_date::date - loss_date::date AS days_to_report,
    status,
    CASE
        WHEN status IN ('Closed', 'Settled','Declined')
             AND closed_date IS NOT NULL
        THEN closed_date::date
        ELSE '{{ var("as_of_date") }}'::date
    END - reported_date::date AS days_open,

    ROUND(total_paid::numeric, 2) AS total_paid,
    payment_count

FROM claims_with_details

ORDER BY claim_id