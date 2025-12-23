from airflow import DAG
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.operators.python import BranchPythonOperator, PythonOperator
from airflow.operators.dummy import DummyOperator
from airflow.hooks.postgres_hook import PostgresHook
from airflow.utils.dates import days_ago
from datetime import timedelta
import logging
from airflow.models.baseoperator import chain

# Определяем аргументы по умолчанию для DAG
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# Найти имена и фамилии клиентов с ТОП-3 минимальной и ТОП-3 максимальной суммой транзакций за весь период (учесть клиентов, у которых нет заказов).
# Возьмём запрос из домашней работы №3
def select_min_max_transactions():
    # Подключаемся к Postgres через Hook
    hook = PostgresHook(postgres_conn_id='postgres_default') 
    sql = """
        with 
            transactions as (
                select
                    o.customer_id,
                    sum(oi.quantity * p.list_price) total_sum
                from 
                    orders o
                join order_items oi 
                    on o.order_id = oi.order_id
                join product p 
                    on oi.product_id = p.product_id
                where
                    o.order_status = 'Approved'
                group by o.customer_id 
            ),
            clients as (
                select
                    c.customer_id ,
                    c.first_name,
                    c.last_name,
                    coalesce(t.total_sum, 0) as total_sum
                from 
                    customer c 
                left join transactions t
                    on c.customer_id = t.customer_id 
                order by
                    c.first_name, c.last_name 
            ),
            min_transaction_sums as (
                select distinct
                    total_sum
                from
                    clients
                order by
                    total_sum
                limit 3		
            ),
            max_transaction_sums as (
                select distinct
                    total_sum
                from
                    clients
                order by
                    total_sum desc
                limit 3		
            )
        select
            'Клиенты с минимальной суммой транзакций' first_name,
            '' last_name,
            0 total_sum
        union all
        select
            c.first_name,
            c.last_name,
            c.total_sum 
        from
            clients c
        join min_transaction_sums mins
            on c.total_sum = mins.total_sum
        union all
        select
            'Клиенты с максимальной суммой транзакций',
            '',
            0
        union all
        select
            c.first_name,
            c.last_name,
            c.total_sum 
        from
            clients c
        join max_transaction_sums maxs
            on c.total_sum = maxs.total_sum"""
    records = hook.get_records(sql)
    
    # Сохраняем результат в текстовый файл
    with open('/opt/airflow/data_files/min_max_transactions.txt', 'w', encoding='utf-8') as f:
        for row in records:
            f.write(str(row) + '\n')
    
    return len(records)


# Найти ТОП-5 клиентов (по общему доходу) в каждом сегменте благосостояния (wealth_segment). Вывести имя, фамилию, сегмент и общий доход. Если в сегменте менее 5 клиентов, вывести всех.
# Так же возьмём запрос из домашней работы №3  
def select_top5_clients():
    # Подключаемся к Postgres через Hook
    hook = PostgresHook(postgres_conn_id='postgres_default') 
    sql = """
            with 
            transactions as (
                select
                    o.customer_id, 
                    sum(oi.quantity * p.list_price) total_sum
                from 
                    orders o
                join order_items oi 
                    on o.order_id = oi.order_id
                join product p 
                    on oi.product_id = p.product_id
                where
                    o.order_status = 'Approved'
                group by o.customer_id 
            ),
            clients as (
                select
                    c.customer_id ,
                    c.first_name,
                    c.last_name,
                    c.wealth_segment,
                    t.total_sum,
                    row_number() over (partition by c.wealth_segment order by t.total_sum desc) rn
                from 
                    customer c 
                join transactions t
                    on c.customer_id = t.customer_id
            )		
        select
            c.wealth_segment,
            c.first_name,
            c.last_name,	
            c.total_sum
        from
            clients c
        where
            rn <= 5"""
    records = hook.get_records(sql)
    
    # Сохраняем результат в текстовый файл
    with open('/opt/airflow/data_files/top5_clients.txt', 'w', encoding='utf-8') as f:
        for row in records:
            f.write(str(row) + '\n')
    
    return len(records)


def check_results(min_max_count, top5_count):
        
    if min_max_count != 0 and top5_count != 0:
        logging.info('Оба запроса успешно вернули данные.')
        return 0
    else:
        if min_max_count == 0:
            logging.error('Ошибка: select_min_max_transactions вернул 0 строк!')
        if top5_count == 0:
            logging.error('Ошибка: select_top5_clients вернул 0 строк!')
        return 1


def dag_status(check_value):
    if check_value == 0:
        logging.info("DAG выполнен успешно.")
    else:
        logging.error("DAG завершился с ошибкой.")


with DAG(
    dag_id='homework_6_dag', # Уникальный идентификатор DAG
    default_args=default_args,
    description='MIPT Homework 6 DAG',
    start_date=days_ago(1), # Дата, с которой DAG начинает быть активным (1 день назад)
    schedule_interval=None, # Запускать вручную, не по расписанию
    catchup=False, # Не запускать пропущенные запуски
    tags=['postgres', 'example'],
) as dag:
    
    # Шаг 1.

    # Создадим таблицу customer и загрузим в неё данные. Если такая таблица есть, удалим её
    load_customer = PostgresOperator(
        task_id="load_customer",
        postgres_conn_id="postgres_default",
        sql="""
        drop table if exists customer;
        create table if not exists customer (
             customer_id int
            ,first_name text
            ,last_name text
            ,gender text
            ,dob date
            ,job_title text
            ,job_industry_category text
            ,wealth_segment text
            ,deceased_indicator text
            ,owns_car text
            ,address text
            ,postcode text
            ,state text
            ,country text
            ,property_valuation int
        );

        copy customer
        from '/tmp/data_files/customer.csv'
        delimiter ';' csv header;
        """
    )

    # Создадим таблицу product и загрузим в неё данные. Если такая таблица есть, удалим её
    load_product = PostgresOperator(
        task_id="load_product",
        postgres_conn_id="postgres_default",
        sql="""
        drop table if exists product;
        create table if not exists product (
             product_id int
            ,brand text
            ,product_line text
            ,product_class text
            ,product_size text
            ,list_price numeric
            ,standard_cost numeric
        );

        truncate table product;

        copy product
        from '/tmp/data_files/product.csv'
        delimiter ',' csv header;
        """
    )

    # Создадим таблицу orders и загрузим в неё данные. Если такая таблица есть, удалим её
    load_orders = PostgresOperator(
        task_id="load_orders",
        postgres_conn_id="postgres_default",
        sql="""
        drop table if exists orders;
        create table if not exists orders (
              order_id int
            ,customer_id int
            ,order_date date
            ,online_order boolean
            ,order_status text
        );

        truncate table orders;

        copy orders
        from '/tmp/data_files/orders.csv'
        delimiter ',' csv header;
        """
    )

    # Создадим таблицу product и загрузим в неё данные. Если такая таблица есть, удалим её
    load_order_items = PostgresOperator(
        task_id="load_order_items",
        postgres_conn_id="postgres_default",
        sql="""
        drop table if exists order_items;
        create table if not exists order_items (
                order_item_id int
            ,order_id int
            ,product_id int
            ,quantity float
            ,item_list_price_at_sale numeric
            ,item_standard_cost_at_sale numeric
        );

        truncate table order_items;

        copy order_items
        from '/tmp/data_files/order_items.csv'
        delimiter ',' csv header;
        """
    )


    # Шаг 2.
	
    # Найти имена и фамилии клиентов с ТОП-3 минимальной и ТОП-3 максимальной суммой транзакций за весь период (учесть клиентов, у которых нет заказов).
    task_min_max = PythonOperator(
        task_id="task_min_max_transactions",
        python_callable=select_min_max_transactions
    )

    # Найти ТОП-5 клиентов (по общему доходу) в каждом сегменте благосостояния (wealth_segment). Вывести имя, фамилию, сегмент и общий доход. Если в сегменте менее 5 клиентов, вывести всех.
    task_top5 = PythonOperator(
       task_id="task_top5_clients",
       python_callable=select_top5_clients
    )


    # Шаг 3. Проверить, что запросы из пункта выше не вернули нулевое количество строк. В случае непрохождения проверки отправить уведомление на почту.
    # Вместо почты просто запишем сообщение в лог
    task_check = PythonOperator(
        task_id="task_check_results",
        python_callable=check_results,
        op_args=[task_min_max.output, task_top5.output]  # передаем количество строк напрямую
    )

    # Шаг 4. Вывести сообщение об успешном или неуспешном выполнении DAG.
    task_status = PythonOperator(
        task_id="dag_status",
        python_callable=dag_status,
        op_args=[task_check.output]
    )


    # Определяем порядок выполнения задач

    all_data_loaded = DummyOperator(task_id="all_data_loaded")
    #all_data_selected = DummyOperator(task_id="all_data_selected")

    [load_customer, load_product, load_orders, load_order_items] >> all_data_loaded >> [task_min_max, task_top5] >> task_check >> task_status

    #[load_customer, load_product, load_orders, load_order_items] >> [task_min_max, task_top5] >> task_check >> task_status

