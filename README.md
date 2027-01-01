# winslow-django

Store [Winslow](https://github.com/winslow-workflow/winslow) sessions, batches and task results in your
database with the Django ORM.

You can query them like any other Django model, and Winslow uses them to restore its sessions and to fill
the Performance tab of its web UI.

## Requirements

- Python 3.12+
- Django 5.2+
- PostgreSQL

## Installation

1. Install the package:

   ```bash
   pip install winslow-django "winslow[serve]" "psycopg[binary]"
   ```

2. Add it to `INSTALLED_APPS` in your Django settings:

   ```python
   INSTALLED_APPS = [
       ...,
       "winslow_django",
   ]
   ```

3. Point `DATABASES` at your PostgreSQL database and create the tables:

   ```bash
   python manage.py migrate winslow
   ```

4. Select the store in your Winslow `settings.py`:

   ```python
   STATE_STORE = "winslow_django.store.DatabaseStateStore"
   ```

5. Start Winslow in the folder that holds `manage.py`:

   ```bash
   export DJANGO_SETTINGS_MODULE=mysite.settings
   winslow serve --endpoints ws web api
   ```

Use a separate database for each environment, such as dev and production.

Your tasks run in the `TIME_ZONE` of the Django settings, so set it to the one they expect.

## Usage

Find the tasks that failed today:

```python
from django.utils import timezone
from winslow_django.models import TaskExecution

TaskExecution.objects.filter(
    status__in=["ERROR", "FAILED"],
    batch__created_at__date=timezone.localdate(),
).values("batch__session__workflow", "name", "last_log")
```

## Models

| Model | Holds |
|---|---|
| `Session` | a run of a workflow, with its parameters |
| `StatusSnapshot` | the last known status of a task in a session |
| `Batch` | a set of tasks started together, with its options and user |
| `TaskExecution` | the result of one task in a batch |
| `Phase` | a step of a task, such as its check or its run, with its duration |
| `ConstraintSpan` | the result and the duration of one constraint |
| `TaskExecutionDetail` | the log and the attributes of a task |

## Development

The tests need Docker for PostgreSQL:

```bash
docker compose up -d --wait
uv run pytest
```

## License

MIT
