import sys, os
sys.path.insert(0, sys.argv[1]); import app as A
from flask import send_file
if sys.argv[3] == "bad": A.HUB = "https://hub-unreachable.invalid"
@A.app.route("/")
def index(): return send_file(os.path.join(sys.argv[1], "m-live.html"))
A.app.run(host="127.0.0.1", port=int(sys.argv[2]))
