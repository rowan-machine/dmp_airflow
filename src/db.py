import psycopg2

def get_warehouse_conn(
    host="postgres",
    dbname="warehouse",
    user="airflow",
    password="airflow",
):
    return psycopg2.connect(
        host=host,
        dbname=dbname,
        user=user,
        password=password,
    )
