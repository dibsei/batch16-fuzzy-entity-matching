create table if not exists stg_standardized_vendor_invoices (
    invoice_id varchar(20) primary key,
    raw_vendor_name varchar(150) not null,
    matched_vendor_id varchar(20) not null,
    matched_vendor_name varchar(150) not null,
    similarity_score numeric(5, 2) not null,
    match_method varchar(20) not null,
    invoice_amount_usd numeric(12, 2) not null,
    invoice_date date not null,
    processed_at timestamp not null default current_timestamp
);