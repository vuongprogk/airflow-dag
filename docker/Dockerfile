FROM apache/airflow:2.9.1-python3.11

USER root
RUN apt-get update && apt-get install -y --no-install-recommends \
    git \
    openssh-client \
    && apt-get clean && rm -rf /var/lib/apt/lists/*

# SSH known hosts for common providers
RUN mkdir -p /home/airflow/.ssh && \
    ssh-keyscan github.com gitlab.com bitbucket.org >> /home/airflow/.ssh/known_hosts && \
    chown -R airflow: /home/airflow/.ssh && \
    chmod 700 /home/airflow/.ssh && \
    chmod 644 /home/airflow/.ssh/known_hosts

USER airflow
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
