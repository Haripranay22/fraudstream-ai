-- Latest analyst decision per alert (#114): later clicks override earlier ones.
select alert_id, disposition, note, analyst, decided_at
from {{ source('raw', 'analyst_dispositions') }}
qualify row_number() over (partition by alert_id order by decided_at desc) = 1
