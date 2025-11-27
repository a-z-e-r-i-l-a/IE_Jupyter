# Dockerfile for the mqtt-pingpong python example

# FROM python:3.8.5-slim-buster
#FROM python@sha256:b45d63d258d28bf2c62a597daaae2a2d92ea79f2ab968fe3fe461e629d6bd77f
FROM python:3.12-slim-bookworm

# Install JupyterLab
RUN pip install --no-cache-dir jupyterlab
# Expose port for JupyterLab
EXPOSE 8093

WORKDIR /app/

# Copy your notebooks or code (optional)
COPY . /app

COPY requirements.txt ./
COPY ui_config/ ./ui_config/

RUN pip install -r requirements.txt
RUN apt-get update 
RUN apt-get install -y iperf3
RUN apt-get install -y iputils-ping
RUN apt-get install -y nmap

# Start JupyterLab
CMD ["jupyter-lab", "--no-browser", "--port=8093", "--ip=0.0.0.0", "--NotebookApp.token=''", "--NotebookApp.password=''", "--allow-root"]

