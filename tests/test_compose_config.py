from pathlib import Path

import yaml


ROOT = Path(__file__).resolve().parents[1]


def test_compose_defines_monitor_and_three_limited_nodes() -> None:
    config = yaml.safe_load((ROOT / "docker-compose.yml").read_text(encoding="utf-8"))
    services = config["services"]

    assert set(services) == {"main-monitor", "node-01", "node-02", "node-03"}
    assert services["main-monitor"]["ports"] == ["9000:9000"]
    assert set(services["main-monitor"]["depends_on"]) == {"node-01", "node-02", "node-03"}
    assert all(
        condition["condition"] == "service_healthy"
        for condition in services["main-monitor"]["depends_on"].values()
    )
    assert services["main-monitor"]["environment"]["DASHBOARD_PORT"] == "9000"
    assert services["main-monitor"]["environment"]["MONITOR_TARGETS"] == (
        "node-01=node-01:9101,node-02=node-02:9102,node-03=node-03:9103"
    )

    for name in ("node-01", "node-02", "node-03"):
        node = services[name]
        assert node["cpus"] > 0
        assert node["mem_limit"].endswith("m")
        assert "ports" not in node
        assert "healthcheck" in node
        assert node["command"] == ["python", "-m", "exporter.exporter"]
