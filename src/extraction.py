import os
import zipfile

from gzip import GzipFile
from io import BytesIO
from google.cloud import storage
from urllib.request import urlopen
from datetime import timedelta, datetime
from concurrent.futures import ThreadPoolExecutor


def get_dates_between(start_date, end_date):
    """
    Gets two dates in the format "YYYY-m-d"
    and returns a list with date class objects of days between the two dates
    """
    start_date = datetime.strptime(start_date, "%Y-%m-%d")
    end_date = datetime.strptime(end_date, "%Y-%m-%d")
    return [
        (start_date + timedelta(days=i))
        for i in range((end_date - start_date).days + 1)
    ]


def extract_single_date(date_obj, BUCKET_NAME):
    """
    Extracts the GDELT data for a single date passed as a date class object, converts it to a .gz file and calls the upload_to_bucket function.
    """
    file_name = "{}.export.CSV.zip".format(date_obj.strftime("%Y%m%d"))
    dw_link = f"https://data.gdeltproject.org/events/{file_name}"
    try:
        with urlopen(dw_link) as data:
            data = BytesIO(data.read())
        with zipfile.ZipFile(data) as z:
            data = z.read(z.namelist()[0])
        gz = BytesIO()
        with GzipFile(fileobj=gz, mode="wb") as gz_out:
            gz_out.write(data)
        gz.seek(0)
        file_name = file_name.replace("zip", "gz")
        upload_to_bucket(gz, file_name, BUCKET_NAME)
    except Exception as e:
        print(e)


def extract_load_data(start_date, end_date, BUCKET_NAME, max_workers=16):
    """
    Orchestrator function, coordinates get_dates_between and extract_single_date
    exploiting multithreading
    """
    try:
        dates = get_dates_between(start_date, end_date)
        with ThreadPoolExecutor(max_workers) as mt:
            mt.map(lambda date: extract_single_date(date, BUCKET_NAME), dates)
    except Exception as e:
        print(e)


def upload_to_bucket(gz_buffer, filename, BUCKET_NAME):
    """
    Take as input the buffer file, a filename and a GCP Bucket Name,
    uploads file in gcp bucket in the ./data directory
    """
    destination = f"data/{filename}"
    project_id = os.getenv("GCP_PROJECT_ID")
    if not project_id:
        raise ValueError("GCP_PROJECT_ID must be set in the .env file")

    client = storage.Client(project=project_id)
    bucket = client.bucket(BUCKET_NAME)
    blob = bucket.blob(destination)
    blob.upload_from_file(gz_buffer, content_type="application/gzip")
