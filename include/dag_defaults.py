"""Settings shared by the three DAGs."""

from datetime import timedelta

# A busy laptop can make a task miss its first call to the Airflow API server
# (httpx.ReadTimeout before any of our code runs). Retrying is the right answer
# for transient failures like that, in class and in production.
DEFAULT_ARGS = {"retries": 2, "retry_delay": timedelta(seconds=30)}
