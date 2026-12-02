"""GET /health for the dashboard, and the error log behind its error count.

Served from the bot's own event loop with aiohttp (a discord.py dependency), so
a bot whose loop is stuck stops answering rather than reporting itself healthy.
What counts as unhealthy, and who may ask, is decided in logic.py.
"""

import collections
import logging

from aiohttp import web

import logic


class RecentErrors(logging.Handler):
    """Keeps the last 24 h of ERROR records: how many, and the newest one's line.

    In memory, so a restart resets it. Attached to the root logger, which
    discord.py's own errors reach too.
    """

    def __init__(self, window=logic.HEALTH_ERROR_WINDOW_SECONDS):
        super().__init__(logging.ERROR)
        self.window = window
        self._times = collections.deque()
        self._latest = None  # (epoch seconds, line)

    def emit(self, record):
        error = record.exc_info[1] if record.exc_info else None
        self._latest = (record.created, logic.health_error_line(record.getMessage(), error))
        self._times.append(record.created)
        self._prune(record.created)

    def summary(self, now):
        """(errors in the window, (epoch seconds, line) of the newest or None)."""
        with self.lock:
            self._prune(now)
            return len(self._times), self._latest if self._times else None

    def _prune(self, now):
        while self._times and self._times[0] <= now - self.window:
            self._times.popleft()


def only_from(allowed):
    """Middleware refusing every request whose peer isn't allowed. The Pi has
    no firewall, so this is the only thing between the page and the LAN."""
    @web.middleware
    async def middleware(request, handler):
        if not logic.address_allowed(request.remote, allowed):
            raise web.HTTPForbidden()
        return await handler(request)
    return middleware


def make_app(report, allowed):
    """report() -> (healthy, JSON-ready body); 200 when healthy, else 503."""
    async def health(request):
        healthy, body = report()
        return web.json_response(body, status=200 if healthy else 503)

    app = web.Application(middlewares=[only_from(allowed)])
    app.router.add_get('/health', health)
    return app


async def start_server(report, port, allowed):
    """Serve make_app on every interface; returns the runner, which must be kept."""
    runner = web.AppRunner(make_app(report, allowed), access_log=None)
    await runner.setup()
    await web.TCPSite(runner, port=port).start()
    return runner
