from __future__ import annotations

import importlib.util
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest


_PATH = Path(__file__).resolve().parents[1] / "examples" / "modelship_src_head.py"
_SPEC = importlib.util.spec_from_file_location("modelship_src_head", _PATH)
launcher = importlib.util.module_from_spec(_SPEC)
_SPEC.loader.exec_module(launcher)


def test_monitor_hook_passes_config_and_restores_original(tmp_path):
    calls = []

    def original(*args, **kwargs):
        calls.append((args, kwargs))
        return "process"

    services = SimpleNamespace(start_monitor=original)
    config = tmp_path / "config.yaml"
    with launcher.monitor_config_hook(services, config):
        assert services.start_monitor(
            "head:6380", "/logs", autoscaling_config=None, autoscaler_v2=True, monitor_ip="10.0.0.1"
        ) == "process"
    assert calls == [
        (("head:6380", "/logs"), {
            "autoscaling_config": str(config), "autoscaler_v2": True, "monitor_ip": "10.0.0.1"
        })
    ]
    assert services.start_monitor is original


def test_ray_builds_v2_monitor_command(tmp_path, monkeypatch):
    import ray._private.node as node
    import ray._private.services as services
    import ray.autoscaler.v2.utils as v2

    commands = []
    monkeypatch.setattr(services, "start_ray_process", lambda command, *args, **kwargs: commands.append(command))
    monkeypatch.setattr(v2, "is_autoscaler_v2", lambda **kwargs: True)
    head = SimpleNamespace(
        gcs_address="10.0.0.1:6380",
        _logs_dir=str(tmp_path),
        _ray_params=SimpleNamespace(autoscaling_config=None),
        kernel_fate_share=False,
        max_bytes=0,
        backup_count=0,
        _node_ip_address="10.0.0.1",
        all_processes={},
        get_log_file_names=lambda *args, **kwargs: (None, None),
    )
    config = tmp_path / "config.yaml"
    with launcher.monitor_config_hook(services, config):
        node.Node.start_monitor(head)
    assert len(commands) == 1
    assert Path(commands[0][2]).as_posix().endswith("/autoscaler/v2/monitor.py")
    assert f"--autoscaling-config={config}" in commands[0]
    assert "--gcs-address=10.0.0.1:6380" in commands[0]
    assert "--monitor-ip=10.0.0.1" in commands[0]


@pytest.mark.parametrize(
    "kwargs, message",
    [
        ({"autoscaling_config": "other", "autoscaler_v2": True}, "Unexpected"),
        ({"autoscaler_v2": True}, "Unexpected"),
    ],
)
def test_monitor_hook_rejects_unexpected_arguments_and_restores(kwargs, message, tmp_path):
    def original(*args, **kwargs):
        pytest.fail("must not start monitor")

    services = SimpleNamespace(start_monitor=original)
    with pytest.raises(RuntimeError, match=message):
        with launcher.monitor_config_hook(services, tmp_path / "config"):
            services.start_monitor("head", "/logs", **kwargs)
    assert services.start_monitor is original


def test_monitor_hook_rejects_missing_or_duplicate_monitor(tmp_path):
    services = SimpleNamespace(start_monitor=lambda **kwargs: None)
    original = services.start_monitor
    with pytest.raises(RuntimeError, match="did not start"):
        with launcher.monitor_config_hook(services, tmp_path / "config"):
            pass
    with pytest.raises(RuntimeError, match="more than one"):
        with launcher.monitor_config_hook(services, tmp_path / "config"):
            services.start_monitor(autoscaling_config=None, autoscaler_v2=True)
            services.start_monitor(autoscaling_config=None, autoscaler_v2=True)
    assert services.start_monitor is original


def test_head_hook_injects_ip_and_restores_hooks(tmp_path):
    calls = []
    services = SimpleNamespace(start_monitor=lambda **kwargs: calls.append(kwargs))
    original_monitor = services.start_monitor
    serve_utils = SimpleNamespace(_own_cluster_init_kwargs=lambda: {"num_cpus": 0})

    def original_head(level):
        calls.append(serve_utils._own_cluster_init_kwargs())
        services.start_monitor(autoscaling_config=None, autoscaler_v2=True)
        return level

    serve_utils.start_head = original_head
    original_kwargs = serve_utils._own_cluster_init_kwargs
    with launcher.head_start_hook(serve_utils, services, tmp_path / "config", "10.0.0.1"):
        assert serve_utils.start_head(3) == 3
        assert services.start_monitor is original_monitor
        assert serve_utils._own_cluster_init_kwargs is original_kwargs
    assert calls == [
        {"num_cpus": 0, "_node_ip_address": "10.0.0.1"},
        {"autoscaling_config": str(tmp_path / "config"), "autoscaler_v2": True},
    ]
    assert serve_utils.start_head is original_head


def test_head_hook_restores_after_failure(tmp_path):
    services = SimpleNamespace(start_monitor=lambda **kwargs: None)
    original_monitor = services.start_monitor
    serve_utils = SimpleNamespace(_own_cluster_init_kwargs=lambda: {"_node_ip_address": "10.0.0.2"})
    serve_utils.start_head = lambda level: serve_utils._own_cluster_init_kwargs()
    original_head = serve_utils.start_head
    original_kwargs = serve_utils._own_cluster_init_kwargs
    with pytest.raises(RuntimeError, match="different Ray node IP"):
        with launcher.head_start_hook(serve_utils, services, tmp_path / "config", "10.0.0.1"):
            serve_utils.start_head(1)
    assert services.start_monitor is original_monitor
    assert serve_utils.start_head is original_head
    assert serve_utils._own_cluster_init_kwargs is original_kwargs


def test_config_path_is_resolved_without_inspecting_contents(tmp_path):
    config = tmp_path / "config"
    config.write_text("contents are not parsed", encoding="utf-8")
    assert launcher.resolve_config_path(str(config)) == config.resolve()


def test_config_path_must_be_an_existing_file(tmp_path):
    with pytest.raises(FileNotFoundError):
        launcher.resolve_config_path(str(tmp_path / "missing"))
    with pytest.raises(ValueError, match="not a regular file"):
        launcher.resolve_config_path(str(tmp_path))


def test_config_path_must_be_readable(tmp_path, monkeypatch):
    config = tmp_path / "config"
    config.touch()

    def deny_open(*args, **kwargs):
        raise PermissionError("not readable")

    monkeypatch.setattr(Path, "open", deny_open)
    with pytest.raises(PermissionError, match="not readable"):
        launcher.resolve_config_path(str(config))


def test_check_versions_rejects_unexpected_ray(monkeypatch):
    versions = {"mship-engine": "0.11.0", "ray": "2.58.0"}
    monkeypatch.setattr(launcher, "version", versions.__getitem__)
    with pytest.raises(RuntimeError, match="ray 2.60.0 is required"):
        launcher.check_versions()


def test_main_requires_config_environment(monkeypatch):
    monkeypatch.delenv("SRC_RAY_AUTOSCALING_CONFIG", raising=False)
    with pytest.raises(ValueError, match="SRC_RAY_AUTOSCALING_CONFIG"):
        launcher.main([])


def test_main_requires_thin_variant(tmp_path, monkeypatch):
    config = tmp_path / "config"
    config.touch()
    monkeypatch.setattr(launcher, "check_versions", lambda: None)
    monkeypatch.setenv("SRC_RAY_AUTOSCALING_CONFIG", str(config))
    monkeypatch.setenv("MSHIP_VARIANT", "cpu")
    with pytest.raises(ValueError, match="MSHIP_VARIANT=thin"):
        launcher.main([])


def test_main_forwards_modelship_args_and_uses_service_environment(tmp_path, monkeypatch):
    import ray._private.services as services

    config = tmp_path / "config"
    config.touch()
    events = []
    monkeypatch.setattr(services, "start_monitor", lambda **kwargs: events.append(("monitor", kwargs)))
    serve_utils = SimpleNamespace(_own_cluster_init_kwargs=lambda: {"num_cpus": 0})

    def start_head(level):
        events.append(("head", level, serve_utils._own_cluster_init_kwargs()))
        services.start_monitor(autoscaling_config=None, autoscaler_v2=True)

    serve_utils.start_head = start_head
    driver = SimpleNamespace(_start=lambda args: serve_utils.start_head(args))

    def modelship_main(argv):
        events.append(("argv", argv))
        driver._start(20)

    modelship = SimpleNamespace(launcher=SimpleNamespace(main=modelship_main), driver=driver)
    cli = SimpleNamespace(
        parse_args=lambda command, argv: (command, argv),
        apply_args_to_env=lambda args: events.append(("args", args)),
    )
    monkeypatch.setitem(sys.modules, "modelship", modelship)
    monkeypatch.setitem(sys.modules, "modelship.utils", SimpleNamespace(cli=cli))
    monkeypatch.setitem(sys.modules, "modelship.utils.cli", cli)
    monkeypatch.setitem(sys.modules, "modelship.deploy", SimpleNamespace(serve_utils=serve_utils))
    monkeypatch.setattr(launcher.importlib, "import_module", lambda name: None)
    monkeypatch.setattr(launcher, "check_versions", lambda: None)
    monkeypatch.setenv("SRC_RAY_AUTOSCALING_CONFIG", str(config))
    monkeypatch.setenv("MSHIP_VARIANT", "thin")
    monkeypatch.setenv("RAY_NODE_IP_ADDRESS", "10.0.0.10")
    monkeypatch.setenv("RAY_enable_autoscaler_v2", "1")
    original_start = driver._start
    launcher.main(["--config", "/models.yaml"])
    assert events == [
        ("args", ("start", ["--config", "/models.yaml"])),
        ("argv", ["start", "--config", "/models.yaml"]),
        ("head", 20, {"num_cpus": 0, "_node_ip_address": "10.0.0.10"}),
        ("monitor", {"autoscaling_config": str(config.resolve()), "autoscaler_v2": True}),
    ]
    assert driver._start is original_start
    assert serve_utils.start_head is start_head
