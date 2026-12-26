"""Pokemon card app — hello world page."""
import os

from flask import Flask

app = Flask(__name__)


PAGE = """<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>Pokemon Card App</title>
  <style>
    :root { color-scheme: dark; }
    body {
      margin: 0; min-height: 100vh; display: grid; place-items: center;
      background: #16181d; color: #f5f6f8;
      font-family: system-ui, -apple-system, "Segoe UI", Roboto, sans-serif;
    }
    .card {
      padding: 3rem 4rem; border-radius: 16px; text-align: center;
      background: #1f2229; border: 1px solid #2e323c;
    }
    h1 { margin: 0 0 .5rem; font-size: 2.2rem; }
    p { margin: 0; color: #a8b0bd; }
  </style>
</head>
<body>
  <div class="card">
    <h1>&#128126; Hello, Pokemon world!</h1>
    <p>The Pokemon card app is up and running.</p>
  </div>
</body>
</html>"""


@app.get("/")
def home():
    return PAGE


if __name__ == "__main__":
    port = int(os.environ.get("DATABRICKS_APP_PORT", "8000"))
    app.run(host="0.0.0.0", port=port)
