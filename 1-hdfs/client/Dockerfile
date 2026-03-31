FROM python:3.11-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY list_datanodes.py .

CMD ["python", "list_datanodes.py"]
