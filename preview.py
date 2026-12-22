"""Capture the running console with an isolated temporary store for CI."""
import asyncio
import tempfile
from pathlib import Path
from aiohttp import web
from playwright.async_api import async_playwright
from studio import application


async def main():
    with tempfile.TemporaryDirectory() as folder:
        runner = web.AppRunner(application(folder,[18991,18992,18993],18990))
        await runner.setup()
        try:
            await web.TCPSite(runner,"127.0.0.1",18990).start()
            async with async_playwright() as playwright:
                browser = await playwright.chromium.launch()
                page = await browser.new_page(viewport={"width":1400,"height":950})
                page.set_default_timeout(15000)
                await page.goto("http://127.0.0.1:18990")
                await page.wait_for_selector(".node.leader")
                await page.locator("#send").click()
                await page.wait_for_selector("#reply.good")
                await page.locator("#entries").get_by_text("course = distributed systems").first.wait_for()
                Path("previews").mkdir(exist_ok=True)
                await page.screenshot(path="previews/cluster.png",full_page=True)
                await page.locator("#fail").click()
                await page.wait_for_selector(".node.offline")
                await page.wait_for_selector(".node.leader")
                await page.locator("[data-op=get]").click()
                await page.locator("#send").click()
                await page.wait_for_function("document.querySelector('#reply').textContent.startsWith('GET')")
                await page.screenshot(path="previews/failover.png",full_page=True)
                await page.set_viewport_size({"width":390,"height":844})
                await page.screenshot(path="previews/mobile.png",full_page=True)
                await browser.close()
        finally:
            await runner.cleanup()


if __name__=="__main__":
    asyncio.run(main())
