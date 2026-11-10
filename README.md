# Regulatory Reporting Data Mart (Berka)

## What the project does

This project builds a credit risk data mart from real, anonymized Czech banking data
(the Berka dataset: about 5,300 clients, 682 loans and one million transactions over
1993-1998).

It takes eight raw CSV files and turns them into a loan portfolio report that shows
exposure, default rate, delinquency and concentration. Along the way, automated data
quality checks control every step, bad rows are set aside instead of being dropped
silently, and totals are reconciled between layers, so each reported figure can be
traced back to the source.

It is regulatory-style reporting, not a Basel capital or IFRS 9 calculation.

## Architecture

```mermaid
flowchart LR
    SRC[8 CSV files] --> B[Bronze<br/>raw copy]
    B --> S[Silver<br/>cleaned and typed]
    S --> G[Gold<br/>star schema]
    G --> R[Superset<br/>report]
```

The data moves through three layers, all stored in PostgreSQL:

- **Bronze**: the raw files loaded as they are.
- **Silver**: cleaned, typed and decoded data; rejected rows are kept in separate tables.
- **Gold**: a star schema with a monthly loan snapshot, ready for reporting.

Each tool has one job:

| Tool | Job |
|---|---|
| PostgreSQL | Stores all the layers |
| Spark (PySpark) | Transforms the data from one layer to the next |
| Great Expectations | Checks data quality between layers and records the results |
| Airflow | Runs the steps in order and stops if a check fails |
| Superset | Displays the report |

Everything runs locally with Docker Compose.

## How to run it

You need Docker (with Compose), Python 3.12 and `make`.

1. Download the eight CSV files of
   [The Berka Dataset](https://www.kaggle.com/datasets/marceloventura/the-berka-dataset)
   from Kaggle and put them in `data/raw/`.

2. Start everything. The first run builds the images and creates a `.env` file with
   generated passwords, which takes a few minutes.

   ```bash
   make up
   ```

3. Check that the setup works:

   ```bash
   make smoke
   ```

4. Open the tools in your browser. The logins are in the `.env` file.

   | Tool | Address | Login in `.env` |
   |---|---|---|
   | Airflow | http://localhost:8080 | `AIRFLOW_ADMIN_USER`, `AIRFLOW_ADMIN_PASSWORD` |
   | Superset | http://localhost:8088 | `SUPERSET_ADMIN_USER`, `SUPERSET_ADMIN_PASSWORD` |

To stop everything, run `make down`. To work on the code locally, `make venv` creates
the Python virtualenv.

> The project is under construction: the environment is ready, and the pipeline and
> report are being built step by step.

## Data

The Berka dataset was prepared by Petr Berka and Marta Sochorova for the PKDD'99
Discovery Challenge. The data files are not included in this repository.
