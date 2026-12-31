from . import create_app
from .backups import start_scheduler

app = create_app()
start_scheduler()

if __name__ == "__main__":
    app.run()
