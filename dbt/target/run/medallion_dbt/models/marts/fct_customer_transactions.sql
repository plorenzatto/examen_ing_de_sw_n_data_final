
  
    
    

    create  table
      "medallion"."main"."fct_customer_transactions__dbt_tmp"
  
    as (
      with tx as (

    select *
    from "medallion"."main"."stg_transactions"

)

select
    customer_id,

    -- cantidad de transacciones por cliente
    count(*) as transaction_count,

    -- suma de montos SOLO de status 'completed'
    sum(
        case 
            when status = 'completed' then amount 
            else 0 
        end
    ) as total_amount_completed,

    -- suma de montos de TODAS las transacciones
    sum(amount) as total_amount_all

from tx
group by customer_id
    );
  
  