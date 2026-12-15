select
    claim_id,
    days_to_report,
    days_open
from {{ ref('claims_summary') }}
where days_to_report < 0
   or days_open < 0