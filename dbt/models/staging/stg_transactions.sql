{% set clean_dir = var('clean_dir') %}
{% set ds_nodash = var('ds_nodash') %}

with source as (

    select *
    from read_parquet(
        '{{ clean_dir }}/transactions_{{ ds_nodash }}_clean.parquet'
    )

)

select
    -- identificadores
    cast(transaction_id as bigint)    as transaction_id,
    cast(customer_id   as bigint)     as customer_id,

    -- monto
    cast(amount        as double)     as amount,

    -- estado de la transacción
    lower(trim(status))              as status,

    -- timestamps / fechas
    cast(transaction_ts   as timestamp) as transaction_ts,
    cast(transaction_date as date)      as transaction_date

from source
