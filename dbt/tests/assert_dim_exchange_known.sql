-- Singular test: san giao dich chi gom 3 san VN (so sanh khong phan biet hoa/thuong).
select symbol, exchange
from {{ ref('dim_symbol') }}
where upper(exchange) not in ('HOSE', 'HNX', 'UPCOM')
