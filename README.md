# Airflow Orchestrated ETL Pipeline (Advanced)

This project implements an advanced ETL pipeline orchestrated by Apache Airflow.

## Project Structure

- `dags/`: Contains the Airflow DAG definitions.
- `docker-compose.yaml`: Configuration for running Airflow and its dependencies (Postgres, Redis) in Docker.
- `.env`: Environment variables (not tracked in Git).

## Features

- **Automated Workflow**: End-to-end data processing using Airflow DAGs.
- **Dockerized Environment**: Fully containerized setup for easy deployment and scalability.
- **Postgres Integration**: Robust data storage and retrieval.

## Setup

1. Ensure Docker and Docker Compose are installed.
2. Initialize Airflow:
   ```bash
   docker compose up airflow-init
   ```
3. Start the services:
   ```bash
   docker compose up -d
   ```
4. Access the UI at [http://localhost:8080](http://localhost:8080) with credentials `airflow`/`airflow`.
