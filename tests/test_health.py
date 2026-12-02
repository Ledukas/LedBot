"""GET /health: the red rules, the 24 h error window, and who may ask."""

import asyncio
import ipaddress
import json
import logging
import time
from datetime import datetime
from unittest.mock import Mock

import pytest
from aiohttp import web
from aiohttp import test_utils

import Functions
import health
import logic

DASHBOARD = "192.168.68.111"
ALL_RUNNING = {'gp_weekly_loop': True, 'invite_poll_loop': True, 'baba_ping': True}


class TestHealthProblems:
    def test_connected_with_every_loop_running_is_healthy(self):
        assert logic.health_problems(None, ALL_RUNNING) == []

    def test_a_brief_reconnect_stays_healthy(self):
        assert logic.health_problems(30, ALL_RUNNING) == []
        assert logic.health_problems(logic.HEALTH_DISCONNECT_GRACE_SECONDS, ALL_RUNNING) == []

    def test_disconnected_past_the_grace_period_is_unhealthy(self):
        [problem] = logic.health_problems(logic.HEALTH_DISCONNECT_GRACE_SECONDS + 1, ALL_RUNNING)
        assert "disconnected from Discord" in problem

    def test_a_stopped_loop_is_unhealthy_and_named(self):
        loops = dict(ALL_RUNNING, invite_poll_loop=False)
        assert logic.health_problems(None, loops) == ["invite_poll_loop is not running"]

    def test_every_problem_is_listed(self):
        loops = dict(ALL_RUNNING, gp_weekly_loop=False, baba_ping=False)
        assert len(logic.health_problems(500, loops)) == 3


class TestWeeklyRunResult:
    def test_running_wins(self):
        assert logic.weekly_run_result(ended=False, snapshot_taken=False, running=True) == "running"

    def test_never_ended_is_interrupted_even_with_the_snapshot_saved(self):
        assert logic.weekly_run_result(ended=False, snapshot_taken=True, running=False) == "interrupted"

    def test_ended_with_the_snapshot_is_taken(self):
        assert logic.weekly_run_result(ended=True, snapshot_taken=True, running=False) == "taken"

    def test_ended_without_it_is_failed(self):
        assert logic.weekly_run_result(ended=True, snapshot_taken=False, running=False) == "failed"


class TestAddressCheck:
    allowed = logic.parse_allowed_addresses(None)

    @pytest.mark.parametrize("remote", [DASHBOARD, "127.0.0.1", "127.0.0.5", "::1", f"::ffff:{DASHBOARD}"])
    def test_dashboard_and_loopback_are_allowed(self, remote):
        assert logic.address_allowed(remote, self.allowed)

    @pytest.mark.parametrize("remote", ["192.168.68.112", "192.168.68.1", "10.0.0.5", "::ffff:192.168.68.50",
                                        "fe80::1", None, "", "not an address"])
    def test_anything_else_is_refused(self, remote):
        assert not logic.address_allowed(remote, self.allowed)

    def test_loopback_is_allowed_even_when_the_list_leaves_it_out(self):
        assert logic.address_allowed("127.0.0.1", ())

    def test_networks_and_several_entries(self):
        allowed = logic.parse_allowed_addresses("192.168.68.111, 10.1.0.0/16  fd00::1")
        assert allowed == (
            ipaddress.ip_network("192.168.68.111/32"),
            ipaddress.ip_network("10.1.0.0/16"),
            ipaddress.ip_network("fd00::1/128"),
        )
        assert logic.address_allowed("10.1.200.3", allowed)
        assert logic.address_allowed("fd00::1", allowed)
        assert not logic.address_allowed("10.2.0.1", allowed)

    def test_blank_means_the_dashboard_pc(self):
        assert logic.parse_allowed_addresses("  ") == (ipaddress.ip_network(DASHBOARD),)

    def test_a_bad_entry_raises(self):
        with pytest.raises(ValueError):
            logic.parse_allowed_addresses("192.168.68.111, dashboard-pc")


class TestPort:
    def test_blank_means_the_default(self):
        assert logic.parse_health_port(None) == logic.DEFAULT_HEALTH_PORT
        assert logic.parse_health_port("") == logic.DEFAULT_HEALTH_PORT

    def test_a_set_port(self):
        assert logic.parse_health_port("9000") == 9000

    @pytest.mark.parametrize("text", ["0", "65536", "-1", "http"])
    def test_a_bad_port_raises(self, text):
        with pytest.raises(ValueError):
            logic.parse_health_port(text)


def error_record(created, message="boom", level=logging.ERROR, exc_info=None):
    record = logging.LogRecord("ledbot", level, __file__, 1, message, None, exc_info)
    record.created = created
    return record


class TestRecentErrors:
    DAY = logic.HEALTH_ERROR_WINDOW_SECONDS

    def test_counts_the_last_24_hours_only(self):
        errors = health.RecentErrors()
        for created in (1000, 2000, 3000):
            errors.handle(error_record(created, f"at {created}"))
        assert errors.summary(3000) == (3, (3000, "at 3000"))
        assert errors.summary(1000 + self.DAY) == (2, (3000, "at 3000"))
        assert errors.summary(3000 + self.DAY - 1) == (1, (3000, "at 3000"))

    def test_nothing_left_means_no_last_error(self):
        errors = health.RecentErrors()
        errors.handle(error_record(1000))
        assert errors.summary(1000 + self.DAY) == (0, None)

    def test_only_errors_count(self):
        logger = logging.getLogger("test_health.only_errors")
        logger.propagate = False
        errors = health.RecentErrors()
        logger.addHandler(errors)
        try:
            logger.warning("not counted")
            logger.info("nor this")
            logger.error("counted")
            logger.critical("and this")
        finally:
            logger.removeHandler(errors)
        count, (_, line) = errors.summary(time.time())
        assert (count, line) == (2, "and this")

    def test_the_line_is_one_redacted_line(self):
        errors = health.RecentErrors()
        errors.handle(error_record(1000, "invite poll failed: GET https://x/m.json?auth=SECRETTOKEN\nsecond line"))
        _, (_, line) = errors.summary(1000)
        assert line == "invite poll failed: GET https://x/m.json?auth=<redacted> second line"

    def test_an_exception_adds_its_type_but_not_its_text(self):
        """Its text can hold anything, such as a member's name; that stays in the journal."""
        errors = health.RecentErrors()
        try:
            {}["Sire_Vhal"]
        except KeyError as e:
            errors.handle(error_record(1000, "Unhandled error in command whois", exc_info=(type(e), e, e.__traceback__)))
        _, (_, line) = errors.summary(1000)
        assert line == "Unhandled error in command whois: KeyError"

    def test_a_long_line_is_cut(self):
        line = logic.health_error_line("x" * 1000)
        assert len(line) == logic.HEALTH_ERROR_LINE_LIMIT and line.endswith("...")


def peer(address):
    transport = Mock()
    transport.get_extra_info.side_effect = lambda name, default=None: (address, 5555) if name == 'peername' else default
    return transport


class TestEndpoint:
    allowed = logic.parse_allowed_addresses(None)

    def serve(self, report, path="/health"):
        async def go():
            async with test_utils.TestClient(test_utils.TestServer(health.make_app(report, self.allowed))) as client:
                response = await client.get(path)
                return response.status, await response.text()
        return asyncio.run(go())

    def test_healthy_is_200_with_the_body(self):
        status, text = self.serve(lambda: (True, {'status': 'ok'}))
        assert (status, json.loads(text)) == (200, {'status': 'ok'})

    def test_unhealthy_is_503(self):
        status, text = self.serve(lambda: (False, {'status': 'unhealthy'}))
        assert (status, json.loads(text)) == (503, {'status': 'unhealthy'})

    def test_other_paths_are_404(self):
        assert self.serve(lambda: (True, {}), "/")[0] == 404

    def test_an_unlisted_peer_is_refused_before_the_handler(self):
        handler = Mock()
        request = test_utils.make_mocked_request("GET", "/health", transport=peer("192.168.68.50"))
        with pytest.raises(web.HTTPForbidden):
            asyncio.run(health.only_from(self.allowed)(request, handler))
        handler.assert_not_called()

    def test_the_dashboard_gets_through(self):
        async def handler(request):
            return "answered"
        request = test_utils.make_mocked_request("GET", "/health", transport=peer(DASHBOARD))
        assert asyncio.run(health.only_from(self.allowed)(request, handler)) == "answered"


@pytest.fixture
def bot(temp_functions_db, no_bot_run, monkeypatch):
    import LedBotCode
    for name in ('gp_weekly_loop', 'invite_poll_loop', 'baba_ping'):
        monkeypatch.setattr(getattr(LedBotCode, name), "is_running", lambda: True)
    monkeypatch.setattr(LedBotCode, "_discord_down_since", None)
    monkeypatch.setattr(LedBotCode, "_invite_poll_failing", {})
    monkeypatch.setattr(LedBotCode, "recent_errors", health.RecentErrors())
    return LedBotCode


class TestHealthReport:
    def test_a_fresh_bot_reports_valid_json(self, bot):
        healthy, body = bot.health_report()
        assert healthy and body['status'] == 'ok' and body['problems'] == []
        # No websocket in a test, so latency is NaN; JSON must not carry it.
        assert body['discord'] == {'connected': True, 'disconnected_s': None, 'latency_ms': None}
        assert body['weekly'] is None and body['errors_24h'] == 0 and body['last_error'] is None
        json.dumps(body, allow_nan=False)

    def test_a_stopped_loop_makes_it_unhealthy(self, bot, monkeypatch):
        monkeypatch.setattr(bot.baba_ping, "is_running", lambda: False)
        healthy, body = bot.health_report()
        assert not healthy and body['loops']['baba_ping'] is False

    def test_disconnect_tracking_keeps_the_first_drop(self, bot, monkeypatch):
        clock = iter([100.0, 400.0])  # the retry reads no clock
        monkeypatch.setattr(bot, "monotonic", lambda: next(clock))
        asyncio.run(bot._note_disconnected())
        asyncio.run(bot._note_disconnected())  # a failed retry
        healthy, body = bot.health_report()
        assert not healthy and body['discord']['disconnected_s'] == 300
        asyncio.run(bot._note_connected())
        assert bot.health_report()[0]

    def test_an_interrupted_weekly_run_is_reported_but_healthy(self, bot):
        asyncio.run(Functions.mark_weekly_run_started("GP2026_11_28"))
        healthy, body = bot.health_report()
        assert healthy
        assert body['weekly']['week'] == "2026-11-28"
        assert body['weekly']['result'] == "interrupted" and body['weekly']['attempts'] == 1

    def test_a_failed_weekly_run_and_errors_are_reported_but_healthy(self, bot):
        asyncio.run(Functions.mark_weekly_run_started("GP2026_11_28"))
        Functions.mark_weekly_runs_ended()
        bot.recent_errors.handle(error_record(time.time(), "weekly GP job failed"))
        healthy, body = bot.health_report()
        assert healthy and body['weekly']['result'] == "failed"
        assert body['errors_24h'] == 1 and body['last_error'] == "weekly GP job failed"

    def test_a_job_that_hasnt_written_its_row_doesnt_relabel_last_week(self, bot, monkeypatch):
        asyncio.run(Functions.mark_weekly_run_started("GP2026_11_21", datetime(2026, 11, 21, 2, 0)))
        Functions.mark_weekly_runs_ended()
        monkeypatch.setattr(Functions, "weekly_job_depth", 1)
        assert bot.health_report()[1]['weekly']['result'] == "failed"
        asyncio.run(Functions.mark_weekly_run_started("GP2026_11_28", datetime(2026, 11, 28, 2, 0)))
        assert bot.health_report()[1]['weekly'] == {
            'week': "2026-11-28", 'result': "running", 'started_at': "2026-11-28T02:00:00", 'attempts': 1,
        }

    def test_an_unreadable_weekly_table_is_logged_once_per_outage(self, bot, monkeypatch, caplog):
        def broken():
            raise RuntimeError("database disk image is malformed")
        monkeypatch.setattr(bot, "_weekly_health_failing", False)
        monkeypatch.setattr(Functions, "last_weekly_run", broken)
        for _ in range(3):
            healthy, body = bot.health_report()
            assert healthy and body['weekly'] == {'result': 'unknown'}
        assert caplog.messages.count("health: could not read the weekly runs") == 1
        monkeypatch.setattr(Functions, "last_weekly_run", lambda: None)
        assert bot.health_report()[1]['weekly'] is None
        monkeypatch.setattr(Functions, "last_weekly_run", broken)
        bot.health_report()
        assert caplog.messages.count("health: could not read the weekly runs") == 2


def test_closing_the_bot_stops_the_health_server(no_bot_run, monkeypatch):
    import LedBotCode

    async def go():
        runner = await health.start_server(lambda: (True, {}), 0, ())
        monkeypatch.setattr(LedBotCode, "_health_runner", runner)
        [site] = runner.sites
        assert site._server.is_serving()
        await LedBotCode.bot.close()
        await LedBotCode.bot.close()  # a second close is harmless
        return site._server.is_serving()

    monkeypatch.setattr(LedBotCode.bot, "_closed", False)
    assert asyncio.run(go()) is False
    assert LedBotCode._health_runner is None


class TestClockGate:
    """The bot doesn't connect before NTP has set the clock (no RTC on the Pi)."""

    def run(self, answers):
        import LedBotCode
        checks, pauses = iter(answers), []
        LedBotCode.wait_for_clock_sync(check=lambda: next(checks), pause=pauses.append)
        return pauses

    def test_a_synced_clock_starts_at_once(self, no_bot_run):
        assert self.run([True]) == []

    def test_an_unsynced_clock_waits_until_synced(self, no_bot_run, caplog):
        assert self.run([False, False, False, True]) == [5, 5, 5]
        assert "waiting for the clock" in caplog.text

    def test_an_unreadable_clock_starts_with_a_warning(self, no_bot_run, caplog):
        assert self.run([None]) == []
        assert "can't tell whether the clock is synchronized" in caplog.text

    def test_the_kernel_check_reads_this_machine(self, no_bot_run):
        import LedBotCode
        assert LedBotCode.clock_synchronized() in (True, False, None)
