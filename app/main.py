from flask import Flask, jsonify

from app.routes import rms


app = Flask(__name__, static_folder=None)

app.register_blueprint(rms)


@app.get("/health")
def health():
  return jsonify({
    "service": "DroneNav RMS",
    "status": "ok",
  })
