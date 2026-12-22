from src.scheduler import scraper_health as sh


class Clock:
    def __init__(self, t=1_800_000_000.0):
        self.t = t

    def __call__(self):
        return self.t


class CocosLayoutChangedError(ValueError):
    pass


def test_layout_change_opens_once_and_backs_off_exponentially_up_to_cap():
    br = sh.ScraperBreaker(clock=Clock())
    sig = sh.classify_failure(CocosLayoutChangedError("Validación fallida: x"))
    assert sig == "layout_changed"
    decisions = [br.record_failure(sig, "x") for _ in range(8)]
    assert [d.opened for d in decisions] == [True] + [False] * 7  # una sola alerta
    assert [d.retry_after_s for d in decisions] == [60, 120, 240, 480, 960, 1800, 1800, 1800]
    assert br.state()["status"] == "down"


def test_transient_errors_open_only_after_threshold():
    br = sh.ScraperBreaker(clock=Clock())
    opened = [br.record_failure("timeout").opened for _ in range(4)]
    assert opened == [False, False, True, False]


def test_success_closes_and_reports_recovery_only_if_it_was_open():
    br = sh.ScraperBreaker(clock=Clock())
    br.record_failure("timeout")
    assert br.record_success() is False  # una falla aislada no es incidente
    br.record_failure("layout_changed")
    assert br.record_success() is True
    assert br.state()["status"] == "ok"


def test_new_deterministic_cause_realerts_but_flapping_transient_does_not():
    br = sh.ScraperBreaker(clock=Clock())
    assert br.record_failure("layout_changed").opened
    assert not br.record_failure("timeout").opened  # sigue abierto, no re-alerta
    assert br.record_failure("auth_failed").opened  # cambió el diagnóstico


def test_validation_message_and_low_confidence_are_classified():
    assert sh.classify_failure(ValueError("Validación fallida: ['sin posiciones']")) == "validation_failed"
    assert sh.classify_failure(ValueError("Confidence 0.40 < 0.7. x")) == "low_confidence"
    assert sh.classify_failure(RuntimeError("boom")) == "error:RuntimeError"


def test_health_file_drives_portfolio_down_reason(tmp_path):
    br = sh.ScraperBreaker(clock=Clock())
    assert sh.portfolio_down_reason(tmp_path) is None  # sin dato no bloquea
    br.record_failure("layout_changed", "x")
    sh.write_health(br.state(), tmp_path)
    assert "Portfolio" in sh.portfolio_down_reason(tmp_path)
    br.record_success()
    sh.write_health(br.state(), tmp_path)
    assert sh.portfolio_down_reason(tmp_path) is None


def test_open_alert_names_the_cause_and_evidence():
    br = sh.ScraperBreaker(clock=Clock())
    d = br.record_failure("layout_changed", "Validación fallida <x>", forensics="/app/logs/forensics/a")
    text = sh.render_open_alert(d, br)
    assert "0 posiciones parseadas" in text and "/app/logs/forensics/a" in text and "&lt;x&gt;" in text
