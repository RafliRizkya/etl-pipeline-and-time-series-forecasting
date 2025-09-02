# ETL Pipeline and Time Series Forecasting

A comprehensive data pipeline that extracts rental transaction data from PostgreSQL, transforms and loads it into BigQuery, performs transaction analysis, and generates 30-day forecasts using Prophet.

## Project Overview

This project implements an end-to-end ETL pipeline with the following capabilities:
- Extract rental data from PostgreSQL database
- Transform and load data into Google BigQuery
- Perform transaction analysis and visualization
- Generate 30-day rental forecasts using Facebook Prophet
- Containerized deployment with Docker

## Project Structure

```
ETL pipeline and Time Series Forecasting/
├── analysis/
│   ├── analysis.ipynb
│   ├── ETL Pipeline and Time Series Forecasting.pptx
│   └── rental_report.csv
├── config/
│   ├── pipeline.yaml
│   └── tables.yaml
├── credentials/
│   └── service-account.json
├── dags/
│   └── daily_etl_dag.py
├── scripts/
│   └── setup.py
├── sql/
├── src/
│   └── operators/
│       └── postgresql_to_bigquery_operator.py
├── utils/
│   └── config_loader.py
├── .env.example
├── .gitignore
├── docker-compose.yml
├── Dockerfile
├── README.md
└── requirements.txt
```

## Prerequisites

- Docker and Docker Compose installed
- Google Cloud Platform account with BigQuery API enabled
- PostgreSQL database with rental transaction data
- Service account credentials for Google Cloud

## Setup Instructions

### 1. Clone Repository
```bash
git clone <repository-url>
cd ETL-PIPELINE-AND-TIME-SERIES-F
```

### 2. Configure Environment
Copy the example environment file and configure your settings:
```bash
cp .env.example .env
```

Edit `.env` file with your database credentials and configuration.

### 3. Add Service Account Credentials
Place your Google Cloud service account JSON file in the `credentials/` directory:
```bash
cp your-service-account.json credentials/service-account.json
```

### 4. Configure Pipeline Settings
Update configuration files in the `config/` directory:
- `pipeline.yaml`: ETL pipeline configuration
- `tables.yaml`: Database table schemas and BigQuery destinations

## Running the Application

### Using Docker Compose
```bash
# Build and start all services
docker-compose up --build

# Run in detached mode
docker-compose up -d

# View logs
docker-compose logs -f

# Stop services
docker-compose down
```

### Manual Setup
If you prefer to run without Docker:
```bash
# Install dependencies
pip install -r requirements.txt

# Run setup script
python scripts/setup.py

# Execute ETL pipeline
python dags/daily_etl_dag.py
```

## Pipeline Components

### ETL Process
1. **Extract**: Connects to PostgreSQL and extracts rental transaction data
2. **Transform**: Cleans and processes data according to business rules
3. **Load**: Uploads transformed data to Google BigQuery tables

### Analysis and Forecasting
1. **Transaction Analysis**: Generates rental frequency reports and visualizations
2. **Time-Series Forecasting**: Uses Prophet to predict rental patterns for next 30 days

## Output Files

- `analysis/rental_report.csv`: Detailed transaction analysis results
- `analysis/ETL Pipeline and Time Series Forecasting.pptx`: PowerPoint presentation with analysis results
- `analysis/analysis.ipynb`: Jupyter notebook with complete analysis workflow

## Configuration

### Database Configuration
Update your `.env` file with PostgreSQL connection details:
```
DB_HOST=your_postgres_host
DB_PORT=5432
DB_NAME=your_database_name
DB_USER=your_username
DB_PASSWORD=your_password
```

### BigQuery Configuration
Ensure your service account has the following permissions:
- BigQuery Data Editor
- BigQuery Job User
- BigQuery Data Viewer

## Monitoring and Logs

The pipeline generates logs for monitoring ETL processes and forecast accuracy. Check Docker logs for real-time monitoring:
```bash
docker-compose logs etl-service
```