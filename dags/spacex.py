from datetime import datetime
from random import randint

import polars as pl
from airflow import DAG
from airflow.models import Variable
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.standard.sensors.filesystem import FileSensor
from telethon.sync import TelegramClient
from telethon.tl.functions.contacts import ImportContactsRequest
from telethon.tl.types import InputPhoneContact


def send_message_tg(**kwargs) -> None:
    ti = kwargs["ti"]
    data = ti.xcom_pull(task_ids="clean_data_spacex", key="return_value")
    try:
        with TelegramClient(
            "/opt/airflow/dags/session_name",
            Variable.get("API_ID"),
            Variable.get("API_HASH"),
        ) as client:
            if not client.is_user_authorized():
                raise Exception("Not authorized. Please pre-authenticate the session.")

            contact = InputPhoneContact(
                client_id=0,
                phone=Variable.get("PHONE_NUMBER"),
                first_name="Temp",
                last_name="",
            )
            result = client(ImportContactsRequest([contact]))

            if result.users:
                usuario = result.users[0]
                client.send_message(usuario.id, "SpaceX data is ready.")
                client.send_message(usuario.id, f"{data['title']}: {data['link']}")
                client.send_message(usuario.id, f"{data['details']}")

                print("Message sent successfully!")
            else:
                print("No users found for the given phone number.")

    except Exception as e:
        print(f"Error sending Telegram message: {e}")
        raise


def clean_data() -> dict:
    data = pl.read_json("/tmp/history.json")
    data = data.with_row_index(name="index")
    len_data = len(data) - 1
    data = data.filter(pl.col("links").is_not_null())
    data = data.filter(pl.col("index") == randint(1, len_data))
    data = data.to_dicts()[0]

    link = data["links"]["article"]
    return {"title": data["title"], "link": link, "details": data["details"]}


with DAG(
    dag_id="spacex",
    description="Fisrt dag using python operator",
    schedule="@once",
    start_date=datetime(2025, 7, 14),
    max_active_runs=1,
) as dag:
    nasa_reponse = BashOperator(
        task_id="nasa_reponse",
        bash_command="sleep 20 && echo 'OK' > /tmp/response_{{ds_nodash}}.txt",
    )

    waiting_nasa_file = FileSensor(
        task_id="waiting_nasa_file",
        filepath="/tmp/response_{{ds_nodash}}.txt",
    )
    get_data_spacex = BashOperator(
        task_id="get_data_spacex",
        bash_command="curl --fail -o /tmp/history.json -L 'https://api.spacexdata.com/v4/history' || exit 1",
    )

    clean_data_spacex = PythonOperator(
        task_id="clean_data_spacex",
        python_callable=clean_data,
    )
    send_alert_tg = PythonOperator(
        task_id="send_alert_tg",
        python_callable=send_message_tg,
    )

    (
        nasa_reponse
        >> waiting_nasa_file
        >> get_data_spacex
        >> clean_data_spacex
        >> send_alert_tg
    )  # type: ignore
