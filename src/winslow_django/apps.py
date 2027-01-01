from django.apps import AppConfig


class WinslowConfig(AppConfig):
    name = "winslow_django"
    # The label is the prefix of each table: winslow_session, winslow_batch.
    label = "winslow"
    verbose_name = "Winslow"
    default_auto_field = "django.db.models.BigAutoField"
