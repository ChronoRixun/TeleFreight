from __future__ import annotations

import os
import threading
import time
import webbrowser

import uvicorn


def main() -> None:
    host = os.environ.get("TELEFREIGHT_HOST", "127.0.0.1")
    port = int(os.environ.get("TELEFREIGHT_PORT", "8790"))
    open_browser = os.environ.get("TELEFREIGHT_NO_BROWSER", "0") != "1"

    if open_browser:
        def _open() -> None:
            time.sleep(1.2)
            webbrowser.open(f"http://{host}:{port}")

        threading.Thread(target=_open, daemon=True).start()

    uvicorn.run(
        "backend.app:app",
        host=host,
        port=port,
        log_level="info",
    )


if __name__ == "__main__":
    main()
