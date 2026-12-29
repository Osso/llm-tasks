"""Exercise the compiled dashboard with an isolated lt database and system Chromium.

uv run --with playwright python tests/request_ui.py
"""

import socket
import subprocess
import tempfile
import time
from pathlib import Path
from urllib.request import urlopen

from playwright.sync_api import expect, sync_playwright


def address():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return "127.0.0.1:" + str(sock.getsockname()[1])


def exercise(page, url):
    page.set_default_timeout(5000)
    task = page.request.post(
        url + "/tasks",
        data={
            "project": "osso-kernel",
            "title": "Measure idle CPU time",
            "description": "Compare https://example.org/report",
        },
    ).json()
    base = url + "/tasks/" + task["id"]
    assert page.request.post(base + "/close").ok
    assert page.request.post(
        base + "/attachments?name=plot.png",
        data=page.screenshot(),
        headers={"Content-Type": "image/png"},
    ).ok
    page.goto(url + "/#" + task["id"])
    expect(page.get_by_role("link", name="https://example.org/report")).to_be_visible()
    page.get_by_text("New linked request").click()
    form = page.locator("#request-form")
    form.get_by_label("Title").fill("Power use against Debian")
    original = "how about power effeciency are we faring against debian?"
    form.get_by_label("Original request").fill(original)
    form.get_by_label("Evidence").fill(
        "Idle CPU time fell from 65.7 to 0.33 ms per second. Watts were not measured."
    )
    form.get_by_text("Save").click()
    expect(page.locator(".request-body")).to_contain_text("Not checked")
    expect(page.locator(".request-body")).to_contain_text("Completed")
    page.screenshot(path="target/request-detail.png")
    page.get_by_role("link", name=task["id"] + " Measure idle CPU time").click()
    expect(page.locator("details")).to_contain_text(original)
    page.locator(".proof img").click()
    assert page.locator(".proof img").evaluate("img => img.naturalWidth") > 0
    page.get_by_text("Correct result").click()
    form.get_by_label("Fulfillment").select_option("partial")
    form.get_by_label("Evidence").fill("CPU time only")
    form.get_by_text("Save").click()
    expect(page.locator("details")).to_contain_text("CPU time only")
    page.reload()
    expect(page.locator("details")).to_contain_text("Partly done")
    assert page.request.get(base).json()["status"] == "completed"
    page.get_by_text("View all evidence").click()
    expect(page.locator(".request-body")).to_contain_text(original)
    expect(page.locator(".request-body")).to_contain_text("CPU time only")


def main():
    with tempfile.TemporaryDirectory() as folder, sync_playwright() as pw:
        token = Path(folder) / "token"
        token.write_text("local-fixture")
        ui = address()
        server = subprocess.Popen(
            [
                "target/debug/lt",
                "serve",
                "--db",
                folder + "/tasks.db",
                "--addr",
                address(),
                "--ui-addr",
                ui,
                "--token-file",
                str(token),
            ]
        )
        try:
            url = "http://" + ui
            for _ in range(50):
                try:
                    with urlopen(url + "/healthz", timeout=1):
                        break
                except OSError:
                    time.sleep(0.05)
            browser = pw.chromium.launch(executable_path="/usr/bin/chromium")
            page = browser.new_page(viewport={"width": 1440, "height": 900})
            page.on("pageerror", lambda error: print(error))
            exercise(page, url)
            browser.close()
        finally:
            server.terminate()
            server.wait(timeout=5)


if __name__ == "__main__":
    main()
