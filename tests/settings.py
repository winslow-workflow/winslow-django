SECRET_KEY = "tests-only"
INSTALLED_APPS = ["winslow_django"]
POSTGRES = {
    "ENGINE": "django.db.backends.postgresql",
    "HOST": "127.0.0.1",
    "PORT": 5499,
    "USER": "winslow",
    "PASSWORD": "winslow",
}
DATABASES = {
    "default": {**POSTGRES, "NAME": "winslow"},
    # The database of the router test.
    "other": {**POSTGRES, "NAME": "other"},
}
USE_TZ = True
TIME_ZONE = "UTC"
