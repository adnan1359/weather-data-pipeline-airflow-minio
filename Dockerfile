FROM apache/airflow:3.1.7

# Copy requirements file
COPY requirements.txt /requirements.txt

# Install additional dependencies
RUN pip install --no-cache-dir -r /requirements.txt
