
  
  create view "medallion"."main"."stg_transactions__dbt_tmp" as (
    


with source as (

    select *
    from read_parquet(
        '/Users/benja/Desktop/MIA-MaestriaIA/IngenieriaDeSoftware/examen_ing_de_sw_n_data_final/data/clean/transactions_20251208_clean.parquet'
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
  );
