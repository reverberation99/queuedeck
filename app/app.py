from . import create_app

from .backups import Store, start_scheduler
from .recovery import worker_guard

_store = Store()
_store.db.parent.mkdir(parents=True, exist_ok=True)
_workers = worker_guard(_store)
app = create_app()
try:
    app.config["SESSION_EPOCH"] = _store.meta.with_suffix(".epoch").read_text()
except FileNotFoundError:
    pass
start_scheduler()

if __name__ == "__main__":
    app.run()
