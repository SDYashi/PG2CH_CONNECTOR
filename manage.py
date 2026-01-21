import os
from app import create_app, db

app = create_app()

@app.cli.command("init-db")
def init_db():
    with app.app_context():
        db.create_all()
    print("DB initialized")

if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int(os.getenv("WEB_PORT","8001")), debug=True)
