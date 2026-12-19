"""Local symbols for parsing the classroom templates. No real destination here."""

from datetime import timezone

from airflow.sdk import get_current_context


def fim_utc():
    """Exclusive end of the collection window."""
    return get_current_context()["dag_run"].start_date.astimezone(timezone.utc).date()
