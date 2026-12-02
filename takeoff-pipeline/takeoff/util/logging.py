import logging
import os

_configured = False


def resolve_level(environ=None, configured=None):
    """Log level to use. Precedence: the TAKEOFF_LOG_LEVEL environment
    variable (kept for existing deployments), then ``[app] log_level`` from
    settings (which itself honours TAKEOFF_APP__LOG_LEVEL), then WARNING.

    Previously only TAKEOFF_LOG_LEVEL was read, so the documented settings
    key had no effect."""
    environ = os.environ if environ is None else environ
    if configured is None:
        from ..config import settings

        configured = settings.section("app").get("log_level")
    level = environ.get("TAKEOFF_LOG_LEVEL") or configured or "WARNING"
    return getattr(logging, str(level).upper(), logging.WARNING)


def configure(level=None):
    global _configured
    if _configured:
        return
    resolved = getattr(logging, str(level).upper(), logging.WARNING) if level else resolve_level()
    logging.basicConfig(
        level=resolved,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    _configured = True


def get_logger(name):
    return logging.getLogger("takeoff." + name)
