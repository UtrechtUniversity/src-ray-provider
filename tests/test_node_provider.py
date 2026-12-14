from __future__ import annotations

import hashlib
import json
import platform
import select
import subprocess
import threading
from concurrent.futures import ThreadPoolExecutor, TimeoutError as FutureTimeoutError
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest
import yaml

from cryptography.hazmat.primitives import serialization
from ray import _version as ray_version
from ray.autoscaler._private.autoscaler import StandardAutoscaler
from ray.autoscaler._private.commands import _bootstrap_config, _set_up_config_for_head_node
from ray.autoscaler._private.node_provider_availability_tracker import NodeAvailabilitySummary
from ray.autoscaler._private.resource_demand_scheduler import ResourceDemandScheduler
from ray.autoscaler._private.util import hash_launch_conf
from ray.autoscaler.tags import (
    NODE_KIND_HEAD,
    NODE_KIND_WORKER,
    STATUS_UP_TO_DATE,
    TAG_RAY_CLUSTER_NAME,
    TAG_RAY_LAUNCH_CONFIG,
    TAG_RAY_NODE_KIND,
    TAG_RAY_NODE_STATUS,
    TAG_RAY_USER_NODE_TYPE,
)
from researchcloud.client import ResearchCloudClient
from researchcloud.config import DEFAULT_CLOUD_NAME
from researchcloud.errors import ApiError
from src_ray_provider.node_provider import (
    DEFAULT_HEAD_CATALOG_ITEM_NAME,
    DEFAULT_OS_FLAVOUR_NAME,
    DEFAULT_WORKER_CATALOG_ITEM_NAME,
    DEFAULT_WORKSPACE_CREATION_TIMEOUT,
    ResearchCloudNodeProvider,
    sanitize_name_component,
)
from src_ray_provider.node_tags import _write_json_object, _workspace_tags_description
from src_ray_provider.node_types import _size_flavour_resources


def _provider_config(**overrides) -> dict:
    config = {
        "co_name": "Example CO",
        "wallet_name": "Example Wallet",
        "ray_public_key_data": PUBLIC_KEY,
        "head_node_type": "head",
        "node_types": {
            "head": {"size_flavour_name": "2 Core - 8 GB"},
            "worker": {"size_flavour_name": "4 Core - 16 GB"},
        },
    }
    config.update(overrides)
    return config


CLUSTER_NAME = "test-cluster"
CLUSTER_PREFIX = f"ray-{CLUSTER_NAME}-"
PUBLIC_KEY = "ssh-ed25519 AAAAfake test@example"
EXPECTED_OPTIONAL_PARAMETERS = {
    "public_key": PUBLIC_KEY,
    "do_setup": "false",
    "version": ray_version.version,
    "python_version": platform.python_version(),
    "packages": "",
}


def test_provider_configuration_uses_defaults():
    provider = ResearchCloudNodeProvider(_provider_config(), CLUSTER_NAME)

    assert provider.cloud_name == DEFAULT_CLOUD_NAME
    assert provider.os_flavour_name == DEFAULT_OS_FLAVOUR_NAME
    assert provider.network_name_hint is None
    assert provider.workspace_creation_timeout == DEFAULT_WORKSPACE_CREATION_TIMEOUT
    assert provider._workspace_creation_options("head") == {
        "catalog_item_name": DEFAULT_HEAD_CATALOG_ITEM_NAME,
        "cloud_name": DEFAULT_CLOUD_NAME,
        "os_flavour_name": DEFAULT_OS_FLAVOUR_NAME,
        "size_flavour_name": "2 Core - 8 GB",
        "use_private_network": True,
        "network_name_hint": None,
        "optional_parameters": EXPECTED_OPTIONAL_PARAMETERS,
    }
    assert provider._workspace_creation_options("worker") == {
        "catalog_item_name": DEFAULT_WORKER_CATALOG_ITEM_NAME,
        "cloud_name": DEFAULT_CLOUD_NAME,
        "os_flavour_name": DEFAULT_OS_FLAVOUR_NAME,
        "size_flavour_name": "4 Core - 16 GB",
        "use_private_network": True,
        "network_name_hint": None,
        "optional_parameters": EXPECTED_OPTIONAL_PARAMETERS,
    }


@pytest.mark.parametrize(
    ("reuse", "node_type"),
    [
        (False, "controller"),
        (False, "worker"),
        (True, "controller"),
        (True, "worker"),
    ],
)
def test_systemd_setup_is_disabled_for_all_nodes(reuse, node_type):
    provider = ResearchCloudNodeProvider(
        _provider_config(
            resume_paused_workspaces=reuse,
            head_node_type="controller",
            node_types={
                "controller": {"size_flavour_name": "2 Core - 8 GB"},
                "worker": {"size_flavour_name": "4 Core - 16 GB"},
            },
        ),
        CLUSTER_NAME,
    )

    assert provider._workspace_creation_options(node_type)["optional_parameters"]["do_setup"] == "false"


def test_provider_configuration_allows_overrides():
    provider = ResearchCloudNodeProvider(
        _provider_config(
            cloud_name="Custom Cloud",
            os_flavour_name="Ubuntu 22.04",
            network_name_hint="ray-private",
            node_types={
                "head": {"size_flavour_name": "2 Core - 8 GB", "catalog_item_name": "Custom Ray Head"},
                "worker": {"size_flavour_name": "8 Core - 32 GB", "catalog_item_name": "Custom Ray Worker"},
            },
        ),
        CLUSTER_NAME,
    )

    assert provider._workspace_creation_options("worker") == {
        "catalog_item_name": "Custom Ray Worker",
        "cloud_name": "Custom Cloud",
        "os_flavour_name": "Ubuntu 22.04",
        "size_flavour_name": "8 Core - 32 GB",
        "use_private_network": True,
        "network_name_hint": "ray-private",
        "optional_parameters": EXPECTED_OPTIONAL_PARAMETERS,
    }


@pytest.mark.parametrize("node_type", ["head", "worker"])
def test_ray_packages_override_is_per_node_type_and_affects_reuse(node_type):
    node_types = {
        "head": {"size_flavour_name": "2 Core - 8 GB"},
        "worker": {"size_flavour_name": "4 Core - 16 GB"},
        "other": {"size_flavour_name": "8 Core - 32 GB"},
    }
    node_types[node_type]["ray_packages"] = " client, tune "
    provider = ResearchCloudNodeProvider(
        _provider_config(node_types=node_types),
        CLUSTER_NAME,
    )
    default_provider = ResearchCloudNodeProvider(_provider_config(), CLUSTER_NAME)

    other_type = "worker" if node_type == "head" else "head"
    assert provider._workspace_creation_options(node_type)["optional_parameters"]["packages"] == "client,tune"
    assert provider._workspace_creation_options(other_type)["optional_parameters"]["packages"] == ""
    assert provider._workspace_creation_options("other")["optional_parameters"]["packages"] == ""
    assert provider._reuse_configuration(node_type, None) != default_provider._reuse_configuration(node_type, None)
    assert provider._reuse_configuration(other_type, None) == default_provider._reuse_configuration(other_type, None)


@pytest.mark.parametrize("node_type", ["head", "worker"])
@pytest.mark.parametrize("packages", ["", " ", "client,", ",client", "client,,tune", "client;bad", [], None, 1])
def test_ray_packages_requires_comma_separated_extra_names(node_type, packages):
    node_types = {
        "head": {"size_flavour_name": "2 Core - 8 GB"},
        "worker": {"size_flavour_name": "4 Core - 16 GB"},
    }
    node_types[node_type]["ray_packages"] = packages
    with pytest.raises(ValueError, match="ray_packages"):
        ResearchCloudNodeProvider(_provider_config(node_types=node_types), CLUSTER_NAME)


@pytest.mark.parametrize("value", ["", "  ", 42, False])
def test_head_workspace_id_must_be_a_non_empty_string_when_present(value):
    with pytest.raises(ValueError, match="head_workspace_id"):
        ResearchCloudNodeProvider(_provider_config(head_workspace_id=value), CLUSTER_NAME)


@pytest.mark.parametrize("timeout", [0, -1, float("inf"), float("nan"), True, "30"])
def test_workspace_creation_timeout_must_be_a_positive_finite_number(timeout):
    with pytest.raises(ValueError, match="workspace_creation_timeout"):
        ResearchCloudNodeProvider(_provider_config(workspace_creation_timeout=timeout), CLUSTER_NAME)


@pytest.mark.parametrize("key", ["co_name", "wallet_name", "head_node_type", "ray_public_key_data"])
def test_required_provider_configuration_must_be_non_empty(key):
    with pytest.raises(ValueError, match=key):
        ResearchCloudNodeProvider(_provider_config(**{key: "  "}), CLUSTER_NAME)


def test_public_key_data_is_required():
    config = _provider_config()
    del config["ray_public_key_data"]
    with pytest.raises(ValueError, match="ray_public_key_data"):
        ResearchCloudNodeProvider(config, CLUSTER_NAME)


def test_exactly_one_sizing_strategy_is_required_for_each_node_type():
    config = _provider_config(node_types={"head": {}, "worker": {"size_flavour_name": "4 Core - 16 GB"}})
    with pytest.raises(ValueError, match="node_types\\['head'\\]"):
        ResearchCloudNodeProvider(config, CLUSTER_NAME)


def test_at_most_one_sizing_strategy_is_allowed_for_each_node_type():
    config = _provider_config(
        node_types={
            "head": {"size_flavour_name": "2 Core - 8 GB", "num_cpu": 2},
            "worker": {"size_flavour_name": "4 Core - 16 GB"},
        }
    )
    with pytest.raises(ValueError, match="node_types\\['head'\\]"):
        ResearchCloudNodeProvider(config, CLUSTER_NAME)


def test_node_types_mapping_is_required():
    config = _provider_config()
    del config["node_types"]
    with pytest.raises(ValueError, match="node_types"):
        ResearchCloudNodeProvider(config, CLUSTER_NAME)


def test_head_node_type_must_be_a_key_in_node_types():
    with pytest.raises(ValueError, match="head_node_type"):
        ResearchCloudNodeProvider(_provider_config(head_node_type="no-such-type"), CLUSTER_NAME)


def test_node_types_must_resolve_to_distinct_catalog_item_and_flavour_pairs():
    config = _provider_config(
        node_types={
            "head": {"size_flavour_name": "2 Core - 8 GB", "catalog_item_name": "Shared Catalog Item"},
            "worker": {"size_flavour_name": "2 Core - 8 GB", "catalog_item_name": "Shared Catalog Item"},
        }
    )
    with pytest.raises(ValueError, match="same SRC"):
        ResearchCloudNodeProvider(config, CLUSTER_NAME)


def test_catalog_item_name_defaults_by_role():
    provider = ResearchCloudNodeProvider(_provider_config(), CLUSTER_NAME)

    assert provider._node_type_configs["head"]["catalog_item_name"] == DEFAULT_HEAD_CATALOG_ITEM_NAME
    assert provider._node_type_configs["worker"]["catalog_item_name"] == DEFAULT_WORKER_CATALOG_ITEM_NAME


def test_catalog_item_name_provider_defaults_apply_to_node_types():
    provider = ResearchCloudNodeProvider(
        _provider_config(
            default_head_catalog_item_name="Custom Head Catalog",
            default_worker_catalog_item_name="Custom Worker Catalog",
        ),
        CLUSTER_NAME,
    )

    assert provider._node_type_configs["head"]["catalog_item_name"] == "Custom Head Catalog"
    assert provider._node_type_configs["worker"]["catalog_item_name"] == "Custom Worker Catalog"


@pytest.mark.parametrize(
    ("name", "resources"),
    [
        ("A10 - 1 GPU", {"CPU": 1, "GPU": 1}),
        ("A10 - 2 GPU", {"CPU": 1, "GPU": 2}),
        ("A10 - 4 GPU", {"CPU": 1, "GPU": 4}),
        ("RTX2080 - 1 GPU", {"CPU": 1, "GPU": 1}),
        ("RTX2080 - 2 GPU", {"CPU": 1, "GPU": 2}),
        ("RTX 6000 - 1 GPU", {"CPU": 1, "GPU": 1}),
        ("RTX 6000 - 2 GPU", {"CPU": 1, "GPU": 2}),
        ("Other accelerator - 3 gpu", {"CPU": 1, "GPU": 3}),
        ("GPU 4 Core - 1x A100", {"CPU": 4, "GPU": 1}),
        ("4 Core - 16 GB", {"CPU": 4}),
        ("Unknown", None),
        ("RTX 6000 - 0 GPU", None),
    ],
)
def test_size_flavour_resources_preserves_only_known_resources(name, resources):
    assert _size_flavour_resources(name) == resources


class TestBootstrapConfig:
    """``bootstrap_config`` lets cluster.yaml authors skip manually duplicating
    ``head_node_type``/``node_types`` under ``provider:`` (see module
    docstring); it derives them from the full cluster config instead.
    """

    @pytest.fixture(autouse=True)
    def mock_catalog_api(self, monkeypatch):
        resolved_catalog_items = []

        class FakeClient:
            async def __aenter__(self):
                return self

            async def __aexit__(self, exc_type, exc_value, traceback):
                return None

            async def resolve_co(self, co_name):
                return {"id": "co-id"}

            async def resolve_wallet(self, wallet_name):
                return {"budgets": [{"products": ["product-id"]}]}

            async def resolve_catalog_item(self, catalog_item_name, co_id, products):
                resolved_catalog_items.append(catalog_item_name)
                return {"name": catalog_item_name}

            async def resolve_offering_and_flavours(
                self, catalog_item, co_id, products, cloud_name, os_flavour_name, size_flavour_name
            ):
                if catalog_item["name"] == DEFAULT_HEAD_CATALOG_ITEM_NAME:
                    size_flavours = [
                        "2 Core - 8 GB",
                        "GPU 4 Core - 1x A100",
                        "A10 - 1 GPU",
                        "1 Core - 8 GB RAM",
                    ]
                else:
                    size_flavours = [
                        "2 Core - 8 GB",
                        "4 Core - 16 GB",
                        "8 Core - 32 GB RAM",
                        "GPU 4 Core - 1x A100",
                        "A10 - 1 GPU",
                        "RTX 6000 - 2 GPU",
                    ]
                return (
                    {"flavours": [{"category": "size", "name": name} for name in size_flavours]},
                    None,
                    None,
                )

        monkeypatch.setattr(
            "src_ray_provider.node_provider.ResearchCloudClient.from_env",
            lambda: FakeClient(),
        )
        monkeypatch.setattr("src_ray_provider.node_provider.cli_logger.verbose", lambda *args, **kwargs: None)
        yield resolved_catalog_items

    @pytest.mark.parametrize("config_path", ["cluster.yaml", "examples/cluster.yaml"])
    def test_ray_bootstrap_validates_example_config_before_provider_bootstrap(self, config_path):
        config = yaml.safe_load((Path(__file__).parent.parent / config_path).read_text())

        result = _bootstrap_config(config, no_config_cache=True)

        assert result["head_node_type"] == "head"
        assert result["provider"]["head_node_type"] == "head"
        assert result["available_node_types"]["head"]["node_config"]["size_flavour_name"] == "1 Core - 8 GB RAM"
        assert "head_1_core_8_gb_ram" not in result["available_node_types"]
        assert result["available_node_types"]["worker_4_core_16_gb"]["resources"] == {"CPU": 4}
        assert "ray.head.default" not in result["available_node_types"]
        assert "ray.worker.default" not in result["available_node_types"]
        assert "_src_node_types_resolved" not in result["provider"]

    def test_ray_bootstrap_uses_provider_default_catalog_item_names(self, mock_catalog_api):
        config = yaml.safe_load((Path(__file__).parent.parent / "examples/cluster.yaml").read_text())
        config["provider"]["default_head_catalog_item_name"] = "Custom Head Catalog"
        config["provider"]["default_worker_catalog_item_name"] = "Custom Worker Catalog"

        result = _bootstrap_config(config, no_config_cache=True)

        assert mock_catalog_api == ["Custom Head Catalog", "Custom Worker Catalog"]
        assert result["available_node_types"]["head"]["node_config"]["catalog_item_name"] == (
            "Custom Head Catalog"
        )
        worker_type = "worker_4_core_16_gb"
        assert result["available_node_types"][worker_type]["node_config"]["catalog_item_name"] == (
            "Custom Worker Catalog"
        )
        assert result["provider"]["node_types"]["head"]["catalog_item_name"] == "Custom Head Catalog"
        assert result["provider"]["node_types"][worker_type]["catalog_item_name"] == "Custom Worker Catalog"

        provider = ResearchCloudNodeProvider(result["provider"], result["cluster_name"])
        assert provider._workspace_creation_options("head")["catalog_item_name"] == "Custom Head Catalog"
        assert provider._workspace_creation_options(worker_type)["catalog_item_name"] == "Custom Worker Catalog"

    @pytest.mark.parametrize("reuse", [False, True])
    def test_ray_bootstrap_starts_head_with_autoscaling_config(self, reuse):
        config = yaml.safe_load((Path(__file__).parent.parent / "examples/cluster.yaml").read_text())
        config["provider"]["resume_paused_workspaces"] = reuse

        result = _bootstrap_config(config, no_config_cache=True)

        assert result["worker_setup_commands"] == []
        assert result["worker_start_ray_commands"] != ["true"]
        assert any("ray start" in command for command in result["worker_start_ray_commands"])
        assert any(
            "ray start" in command
            and "--autoscaling-config=ray_bootstrap_config.yaml" in command
            and "--num-cpus=0" in command
            for command in result["head_start_ray_commands"]
        )
        assert result["available_node_types"][result["head_node_type"]]["resources"]["CPU"] == 0
        provider = ResearchCloudNodeProvider(result["provider"], result["cluster_name"])
        _, config_file = _set_up_config_for_head_node(result, provider, no_restart=False)
        with config_file:
            assert "~/ray_bootstrap_config.yaml" in result["file_mounts"]
            autoscaler_config = json.loads(Path(config_file.name).read_text())
        assert autoscaler_config["provider"]["type"] == "external"
        assert autoscaler_config["max_workers"] == config["max_workers"]
        assert result["available_node_types"]["head"]["node_config"]["catalog_item_name"] == (
            DEFAULT_HEAD_CATALOG_ITEM_NAME
        )
        assert result["provider"]["node_types"]["head"]["catalog_item_name"] == DEFAULT_HEAD_CATALOG_ITEM_NAME

    @pytest.mark.parametrize("reuse", [False, True])
    def test_bootstrap_preserves_worker_commands(self, reuse):
        config = yaml.safe_load((Path(__file__).parent.parent / "cluster.yaml").read_text())
        config["provider"]["resume_paused_workspaces"] = reuse
        config["worker_setup_commands"] = ["echo worker setup"]
        config["worker_start_ray_commands"] = ["echo worker start"]
        config["head_start_ray_commands"] = ["echo head start"]
        config["setup_commands"] = ["echo shared setup"]
        config["available_node_types"] = {
            "worker_4_core_16_gb": {"worker_setup_commands": ["echo node setup"]}
        }

        result = _bootstrap_config(config, no_config_cache=True)
        assert result["worker_setup_commands"] == ["echo shared setup", "echo worker setup"]
        assert result["available_node_types"]["worker_4_core_16_gb"]["worker_setup_commands"] == [
            "echo node setup"
        ]
        assert result["worker_start_ray_commands"][-1] == "echo worker start"
        assert any("ray start" in command for command in result["worker_start_ray_commands"])
        assert result["head_start_ray_commands"][-1] == "echo head start"
        assert "echo shared setup" in result["head_setup_commands"]

    def test_worker_start_waits_for_provisioned_environment(self, tmp_path):
        config = yaml.safe_load((Path(__file__).parent.parent / "cluster.yaml").read_text())
        commands = _bootstrap_config(config, no_config_cache=True)["worker_start_ray_commands"]
        wait_command, stop_command, start_command = commands
        shell_functions = 'sleep() { echo waiting; read -r ignored; }; ray() { printf "ray %s\\n" "$*"; }; '

        process = subprocess.Popen(
            ["bash", "-c", shell_functions + wait_command],
            cwd=tmp_path,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        try:
            assert select.select([process.stdout], [], [], 5)[0], "worker did not wait for the environment"
            assert process.stdout.readline().strip() == "waiting"
            assert process.poll() is None
            (tmp_path / "ray_worker.env").write_text(
                "RAY_NODE_IP_ADDRESS=10.0.0.2\nRAY_HEAD_IP=10.0.0.1\nRAY_PORT=6380\n"
            )
            stdout, stderr = process.communicate(input="\n", timeout=5)
            assert process.returncode == 0, stderr
            assert stdout == ""
        finally:
            if process.poll() is None:
                process.kill()
                process.communicate()

        ready = subprocess.run(
            ["bash", "-c", shell_functions + wait_command],
            cwd=tmp_path,
            capture_output=True,
            text=True,
            check=True,
            timeout=5,
        )
        assert ready.stdout == ""

        result = subprocess.run(
            ["bash", "-c", shell_functions + stop_command + "; " + start_command],
            cwd=tmp_path,
            capture_output=True,
            text=True,
            check=True,
        )
        assert result.stdout.splitlines() == [
            "ray stop",
            "ray start --disable-usage-stats --node-ip-address 10.0.0.2 --address 10.0.0.1:6380",
        ]

    def test_ray_bootstrap_merges_partial_generated_node_type_override(self):
        config = yaml.safe_load((Path(__file__).parent.parent / "examples/cluster.yaml").read_text())
        config["available_node_types"] = {"worker_4_core_16_gb": {"max_workers": 2}}

        result = _bootstrap_config(config, no_config_cache=True)

        assert result["head_node_type"] == "head"
        assert result["available_node_types"]["worker_4_core_16_gb"]["max_workers"] == 2
        assert result["available_node_types"]["worker_4_core_16_gb"]["resources"] == {"CPU": 4}

    def test_ray_bootstrap_preserves_explicit_head_workspace_id(self):
        config = yaml.safe_load((Path(__file__).parent.parent / "cluster.yaml").read_text())
        config["provider"]["head_workspace_id"] = "manual-workspace-id"

        result = _bootstrap_config(config, no_config_cache=True)

        assert result["provider"]["head_workspace_id"] == "manual-workspace-id"
        assert ResearchCloudNodeProvider(result["provider"], result["cluster_name"]).head_workspace_id == (
            "manual-workspace-id"
        )

    def test_autoscaler_config_contains_only_one_default_head_type(self):
        config = yaml.safe_load((Path(__file__).parent.parent / "examples/cluster.yaml").read_text())
        result = _bootstrap_config(config, no_config_cache=True)
        provider = ResearchCloudNodeProvider(result["provider"], result["cluster_name"])

        _, config_file = _set_up_config_for_head_node(result, provider, no_restart=False)
        with config_file:
            autoscaler_config = json.loads(Path(config_file.name).read_text())

        assert autoscaler_config["head_node_type"] == "head"
        assert autoscaler_config["provider"]["head_node_type"] == "head"
        assert autoscaler_config["available_node_types"]["head"]["node_config"]["size_flavour_name"] == (
            "1 Core - 8 GB RAM"
        )
        assert "head_1_core_8_gb_ram" not in autoscaler_config["available_node_types"]
        assert "head_1_core_8_gb_ram" not in autoscaler_config["provider"]["node_types"]

    def test_ray_bootstrap_merges_partial_head_override(self):
        config = yaml.safe_load((Path(__file__).parent.parent / "examples/cluster.yaml").read_text())
        config["head_node_type"] = "head"
        config["available_node_types"] = {"head": {"resources": {"custom": 1}}}

        result = _bootstrap_config(config, no_config_cache=True)

        assert result["available_node_types"]["head"]["resources"] == {"CPU": 0, "custom": 1}
        assert result["available_node_types"]["head"]["max_workers"] == 0
        assert "head_1_core_8_gb_ram" not in result["available_node_types"]

    def test_ray_bootstrap_preserves_explicit_head_and_custom_node(self):
        config = yaml.safe_load((Path(__file__).parent.parent / "cluster.yaml").read_text())
        config["head_node_type"] = "head_2_core_8_gb"
        config["available_node_types"] = {
            "custom_worker": {
                "resources": {"CPU": 8},
                "node_config": {
                    "catalog_item_name": "Custom Ray Worker",
                    "size_flavour_name": "8 Core - 32 GB RAM",
                },
            }
        }

        result = _bootstrap_config(config, no_config_cache=True)

        assert result["head_node_type"] == "head_2_core_8_gb"
        assert result["provider"]["head_node_type"] == "head_2_core_8_gb"
        assert result["available_node_types"]["head_2_core_8_gb"]["resources"] == {"CPU": 0}
        assert result["available_node_types"]["custom_worker"]["resources"] == {"CPU": 8}
        assert result["provider"]["node_types"]["custom_worker"]["catalog_item_name"] == "Custom Ray Worker"

    def test_explicit_head_cpu_resources_override_default(self):
        config = yaml.safe_load((Path(__file__).parent.parent / "examples/cluster.yaml").read_text())
        config["head_node_type"] = "head"
        config["available_node_types"] = {"head": {"resources": {"CPU": 2}}}

        result = _bootstrap_config(config, no_config_cache=True)

        assert result["available_node_types"]["head"]["resources"] == {"CPU": 2}

    def test_copies_head_node_type_from_cluster_config_top_level(self):
        cluster_config = {
            "cluster_name": CLUSTER_NAME,
            "head_node_type": "head",
            "available_node_types": {"head": {"node_config": {"size_flavour_name": "2 Core - 8 GB"}}},
            "provider": {"co_name": "Example CO", "wallet_name": "Example Wallet"},
        }

        result = ResearchCloudNodeProvider.bootstrap_config(cluster_config)

        assert result["provider"]["head_node_type"] == "head"

    def test_generates_flavour_node_types_and_uses_smallest_cpu_head_by_default(self):
        cluster_config = {
            "cluster_name": CLUSTER_NAME,
            "max_workers": 4,
            "provider": {"co_name": "Example CO", "wallet_name": "Example Wallet"},
        }

        result = ResearchCloudNodeProvider.bootstrap_config(cluster_config)

        assert result["head_node_type"] == "head"
        assert result["available_node_types"]["head"] == {
            "min_workers": 0,
            "max_workers": 0,
            "resources": {"CPU": 0},
            "node_config": {
                "catalog_item_name": DEFAULT_HEAD_CATALOG_ITEM_NAME,
                "size_flavour_name": "1 Core - 8 GB RAM",
            },
        }
        assert "head_gpu_4_core_1x_a100" not in result["available_node_types"]
        assert "head_a10_1_gpu" not in result["available_node_types"]
        assert result["available_node_types"]["worker_gpu_4_core_1x_a100"]["resources"] == {
            "CPU": 4,
            "GPU": 1,
        }
        assert result["available_node_types"]["worker_4_core_16_gb"]["max_workers"] == 4
        assert result["available_node_types"]["worker_4_core_16_gb"]["node_config"]["catalog_item_name"] == (
            DEFAULT_WORKER_CATALOG_ITEM_NAME
        )
        assert "head_1_core_8_gb_ram" not in result["available_node_types"]
        assert result["provider"]["head_node_type"] == "head"

    def test_gpu_flavours_without_cpu_counts_get_default_and_can_be_overridden(self, caplog):
        config = yaml.safe_load((Path(__file__).parent.parent / "examples/cluster.yaml").read_text())
        config["available_node_types"] = {
            "worker_a10_1_gpu": {"resources": {"CPU": 8}},
        }

        result = _bootstrap_config(config, no_config_cache=True)
        node_types = result["available_node_types"]

        assert node_types["worker_a10_1_gpu"]["resources"] == {"CPU": 8, "GPU": 1}
        assert node_types["worker_a10_1_gpu"]["node_config"]["size_flavour_name"] == "A10 - 1 GPU"
        assert node_types["worker_rtx_6000_2_gpu"]["resources"] == {"CPU": 1, "GPU": 2}
        assert result["provider"]["node_types"]["worker_rtx_6000_2_gpu"]["size_flavour_name"] == (
            "RTX 6000 - 2 GPU"
        )
        warnings = [record.getMessage() for record in caplog.records if record.name == "src_ray_provider.node_provider"]
        assert warnings == []

        scheduler = ResourceDemandScheduler(None, node_types, 4, result["head_node_type"], 1)
        assert scheduler.is_feasible({"CPU": 8, "GPU": 1})
        assert scheduler.is_feasible({"CPU": 0.1, "GPU": 1})
        assert scheduler.is_feasible({"CPU": 0.1, "GPU": 2})
        assert not scheduler.is_feasible({"CPU": 2, "GPU": 2})

    @pytest.mark.parametrize("reuse", [False, True])
    def test_no_cpu_only_head_flavours_fails(self, monkeypatch, reuse):
        fake_client = ResearchCloudClient.from_env()
        fake_client.resolve_offering_and_flavours = AsyncMock(return_value=(
            {"flavours": [
                {"category": "size", "name": "RTX 6000 - 2 GPU"},
                {"category": "size", "name": "A10 - 1 GPU"},
                {"category": "size", "name": "GPU 4 Core - 1x A100"},
            ]},
            None,
            None,
        ))
        monkeypatch.setattr("src_ray_provider.node_provider.ResearchCloudClient.from_env", lambda: fake_client)
        config = {
            "cluster_name": CLUSTER_NAME,
            "provider": {
                "co_name": "Example CO",
                "wallet_name": "Example Wallet",
                "resume_paused_workspaces": reuse,
            },
        }

        with pytest.raises(ValueError, match="No usable CPU-only size flavours"):
            ResearchCloudNodeProvider.bootstrap_config(config)

    def test_partial_head_override_merges_with_smallest_head_flavour(self):
        cluster_config = {
            "cluster_name": CLUSTER_NAME,
            "provider": {"co_name": "Example CO", "wallet_name": "Example Wallet"},
            "available_node_types": {"head": {"resources": {"custom": 1}}},
        }

        result = ResearchCloudNodeProvider.bootstrap_config(cluster_config)
        provider = ResearchCloudNodeProvider(result["provider"], CLUSTER_NAME)

        assert result["head_node_type"] == "head"
        assert result["available_node_types"]["head"]["resources"] == {"CPU": 0, "custom": 1}
        assert provider._workspace_creation_options("head")["size_flavour_name"] == "1 Core - 8 GB RAM"
        assert "head_1_core_8_gb_ram" not in result["available_node_types"]

    def test_user_config_overrides_generated_node_fields_and_can_select_custom_catalog_item(self):
        cluster_config = {
            "cluster_name": CLUSTER_NAME,
            "max_workers": 4,
            "head_node_type": "head_2_core_8_gb",
            "available_node_types": {
                "worker_4_core_16_gb": {
                    "max_workers": 2,
                    "node_config": {"catalog_item_name": "Custom Ray Worker"},
                },
                "custom_worker": {
                    "min_workers": 0,
                    "max_workers": 1,
                    "resources": {"CPU": 8},
                    "node_config": {
                        "catalog_item_name": "Custom Ray Worker",
                        "size_flavour_name": "8 Core - 32 GB RAM",
                    },
                },
            },
            "provider": {"co_name": "Example CO", "wallet_name": "Example Wallet"},
        }

        result = ResearchCloudNodeProvider.bootstrap_config(cluster_config)

        assert result["available_node_types"]["worker_4_core_16_gb"]["max_workers"] == 2
        assert result["available_node_types"]["worker_4_core_16_gb"]["node_config"] == {
            "catalog_item_name": "Custom Ray Worker",
            "size_flavour_name": "4 Core - 16 GB",
        }
        assert result["provider"]["node_types"]["worker_4_core_16_gb"]["catalog_item_name"] == (
            "Custom Ray Worker"
        )
        assert result["available_node_types"]["custom_worker"]["node_config"]["catalog_item_name"] == (
            "Custom Ray Worker"
        )
        assert result["provider"]["node_types"]["custom_worker"] == {
            "catalog_item_name": "Custom Ray Worker",
            "size_flavour_name": "8 Core - 32 GB RAM",
        }

    def test_ray_packages_propagate_from_node_config(self):
        cluster_config = {
            "cluster_name": CLUSTER_NAME,
            "max_workers": 1,
            "head_node_type": "head",
            "available_node_types": {
                "head": {"node_config": {"ray_packages": "default,client"}},
                "worker_4_core_16_gb": {"node_config": {"ray_packages": "client,tune"}},
            },
            "provider": {"co_name": "Example CO", "wallet_name": "Example Wallet"},
        }

        result = ResearchCloudNodeProvider.bootstrap_config(cluster_config)
        provider = ResearchCloudNodeProvider(result["provider"], CLUSTER_NAME)

        assert result["provider"]["node_types"]["head"]["ray_packages"] == "default,client"
        assert provider._workspace_creation_options("head")["optional_parameters"]["packages"] == "default,client"
        assert result["provider"]["node_types"]["worker_4_core_16_gb"]["ray_packages"] == "client,tune"
        assert provider._workspace_creation_options("worker_4_core_16_gb")["optional_parameters"]["packages"] == (
            "client,tune"
        )

    def test_preserves_head_setup_commands(self):
        cluster_config = {
            "cluster_name": CLUSTER_NAME,
            "head_node_type": "head",
            "available_node_types": {},
            "provider": {"co_name": "Example CO", "wallet_name": "Example Wallet"},
            "head_setup_commands": ["echo custom setup"],
        }

        result = ResearchCloudNodeProvider.bootstrap_config(cluster_config)

        assert result["head_setup_commands"] == ["echo custom setup"]

    def test_defaults_head_setup_commands_to_empty_list(self):
        cluster_config = {
            "cluster_name": CLUSTER_NAME,
            "provider": {"co_name": "Example CO", "wallet_name": "Example Wallet"},
        }

        result = ResearchCloudNodeProvider.bootstrap_config(cluster_config)

        assert result["head_setup_commands"] == []

    def test_derives_node_types_from_available_node_types_node_config(self):
        cluster_config = {
            "cluster_name": CLUSTER_NAME,
            "head_node_type": "head",
            "available_node_types": {
                "head": {"node_config": {"size_flavour_name": "2 Core - 8 GB"}},
                "worker": {
                    "node_config": {
                        "size_flavour_name": "4 Core - 16 GB",
                        "catalog_item_name": "Custom Worker Item",
                    }
                },
            },
            "provider": {"co_name": "Example CO", "wallet_name": "Example Wallet"},
        }

        result = ResearchCloudNodeProvider.bootstrap_config(cluster_config)

        assert result["provider"]["node_types"]["head"] == {
            "catalog_item_name": DEFAULT_HEAD_CATALOG_ITEM_NAME,
            "size_flavour_name": "2 Core - 8 GB",
        }
        assert result["provider"]["node_types"]["worker"] == {
            "size_flavour_name": "4 Core - 16 GB",
            "catalog_item_name": "Custom Worker Item",
        }
        assert "head_2_core_8_gb" not in result["provider"]["node_types"]
        assert "worker_8_core_32_gb_ram" in result["provider"]["node_types"]

    def test_num_cpu_override_replaces_generated_flavour_without_duplicate_node_mapping(self):
        cluster_config = {
            "cluster_name": CLUSTER_NAME,
            "head_node_type": "head",
            "available_node_types": {
                "head": {"node_config": {"size_flavour_name": "2 Core - 8 GB"}},
                "worker": {"node_config": {"num_cpu": 4}},
            },
            "provider": {"co_name": "Example CO", "wallet_name": "Example Wallet"},
        }

        result = ResearchCloudNodeProvider.bootstrap_config(cluster_config)

        assert result["available_node_types"]["worker"]["node_config"] == {"num_cpu": 4}
        assert "worker_4_core_16_gb" not in result["available_node_types"]

    def test_num_cpu_head_override_keeps_the_smallest_head_flavour_as_default(self):
        cluster_config = {
            "cluster_name": CLUSTER_NAME,
            "provider": {"co_name": "Example CO", "wallet_name": "Example Wallet"},
            "available_node_types": {
                "custom_head": {
                    "node_config": {
                        "catalog_item_name": DEFAULT_HEAD_CATALOG_ITEM_NAME,
                        "num_cpu": 1,
                    }
                }
            },
        }

        result = ResearchCloudNodeProvider.bootstrap_config(cluster_config)

        assert result["head_node_type"] == "custom_head"
        assert "head" not in result["available_node_types"]

    def test_does_not_override_an_explicit_provider_head_node_type(self):
        cluster_config = {
            "cluster_name": CLUSTER_NAME,
            "head_node_type": "head",
            "available_node_types": {"head": {"node_config": {"size_flavour_name": "2 Core - 8 GB"}}},
            "provider": {
                "co_name": "Example CO",
                "wallet_name": "Example Wallet",
                "head_node_type": "explicit-override",
            },
        }

        result = ResearchCloudNodeProvider.bootstrap_config(cluster_config)

        assert result["provider"]["head_node_type"] == "explicit-override"

    def test_does_not_override_an_explicit_provider_node_types(self):
        explicit_node_types = {"head": {"size_flavour_name": "explicit-override"}}
        cluster_config = {
            "cluster_name": CLUSTER_NAME,
            "head_node_type": "head",
            "available_node_types": {"head": {"node_config": {"size_flavour_name": "2 Core - 8 GB"}}},
            "provider": {
                "co_name": "Example CO",
                "wallet_name": "Example Wallet",
                "node_types": explicit_node_types,
            },
        }

        result = ResearchCloudNodeProvider.bootstrap_config(cluster_config)

        assert result["provider"]["node_types"] == explicit_node_types

    def test_bootstrapped_config_constructs_a_working_provider(self):
        cluster_config = {
            "cluster_name": CLUSTER_NAME,
            "head_node_type": "head",
            "available_node_types": {
                "head": {"node_config": {"size_flavour_name": "2 Core - 8 GB"}},
                "worker": {"node_config": {"size_flavour_name": "4 Core - 16 GB"}},
            },
            "provider": {"co_name": "Example CO", "wallet_name": "Example Wallet"},
        }

        result = ResearchCloudNodeProvider.bootstrap_config(cluster_config)
        provider = ResearchCloudNodeProvider(result["provider"], CLUSTER_NAME)

        assert provider.head_node_type == "head"
        assert provider._node_type_configs["worker"]["size_flavour_name"] == "4 Core - 16 GB"

    def test_rejects_ssh_public_key_without_ssh_private_key(self):
        """Ray only syncs auth.ssh_private_key onto the head node (so its
        autoscaler monitor can SSH into newly created workers) when it is
        explicitly set. Without it, workers are created successfully but
        every SSH attempt into them fails with "permission denied" -- fail
        fast here instead.
        """
        cluster_config = {
            "cluster_name": CLUSTER_NAME,
            "available_node_types": {},
            "auth": {"ssh_user": "ray", "ssh_public_key": "~/.ssh/id_rsa.pub"},
        }

        with pytest.raises(ValueError, match="ssh_public_key.*ssh_private_key.*must both be set"):
            ResearchCloudNodeProvider.bootstrap_config(cluster_config)

    def test_rejects_ssh_private_key_without_ssh_public_key(self):
        cluster_config = {
            "cluster_name": CLUSTER_NAME,
            "available_node_types": {},
            "auth": {"ssh_user": "ray", "ssh_private_key": "~/.ssh/id_rsa"},
        }

        with pytest.raises(ValueError, match="ssh_public_key.*ssh_private_key.*must both be set"):
            ResearchCloudNodeProvider.bootstrap_config(cluster_config)

    def test_derives_ray_public_key_from_ssh_public_key_file_contents(self, tmp_path):
        key_path = tmp_path / "id_rsa.pub"
        key_path.write_text("ssh-ed25519 AAAAfake user@example\n", encoding="utf-8")
        cluster_config = {
            "cluster_name": CLUSTER_NAME,
            "available_node_types": {},
            "provider": {"co_name": "Example CO", "wallet_name": "Example Wallet"},
            "auth": {
                "ssh_user": "ray",
                "ssh_public_key": str(key_path),
                "ssh_private_key": str(tmp_path / "id_rsa"),
            },
        }

        result = ResearchCloudNodeProvider.bootstrap_config(cluster_config)

        assert result["provider"]["ray_public_key_data"] == "ssh-ed25519 AAAAfake user@example"
        assert "ssh_public_key" not in result["auth"]
        assert result["auth"]["ssh_private_key"] == str(tmp_path / "id_rsa")

    def test_rejects_literal_public_key_instead_of_file_path(self):
        cluster_config = {
            "cluster_name": CLUSTER_NAME,
            "available_node_types": {},
            "auth": {
                "ssh_user": "ray",
                "ssh_public_key": "ssh-ed25519 AAAAfake user@example",
                "ssh_private_key": "~/.ssh/id_rsa",
            },
        }

        with pytest.raises(FileNotFoundError):
            ResearchCloudNodeProvider.bootstrap_config(cluster_config)

    def test_public_key_file_overrides_provider_public_key_data(self, tmp_path):
        key_path = tmp_path / "id_ed25519.pub"
        key_path.write_text(PUBLIC_KEY + "\n", encoding="utf-8")
        cluster_config = {
            "cluster_name": CLUSTER_NAME,
            "available_node_types": {},
            "auth": {
                "ssh_user": "ray",
                "ssh_public_key": str(key_path),
                "ssh_private_key": "~/.ssh/id_rsa",
            },
            "provider": {
                "co_name": "Example CO",
                "wallet_name": "Example Wallet",
                "ray_public_key_data": "explicit-override",
            },
        }

        result = ResearchCloudNodeProvider.bootstrap_config(cluster_config)

        assert result["provider"]["ray_public_key_data"] == PUBLIC_KEY
        assert "ssh_public_key" not in result["auth"]

    @pytest.mark.parametrize("private_key", [None, "", "   "])
    @pytest.mark.parametrize("public_key", [None, "id_ed25519.pub"])
    def test_rejects_embedded_public_key_without_private_key(self, private_key, public_key):
        cluster_config = {
            "cluster_name": CLUSTER_NAME,
            "auth": {"ssh_private_key": private_key, "ssh_public_key": public_key},
            "provider": {"ray_public_key_data": PUBLIC_KEY},
        }

        with pytest.raises(ValueError, match="ssh_private_key.*provider.ray_public_key_data"):
            ResearchCloudNodeProvider.bootstrap_config(cluster_config)

    def test_rebootstraps_embedded_public_key_without_public_key_file(self, tmp_path, monkeypatch):
        cluster_config = {
            "cluster_name": CLUSTER_NAME,
            "available_node_types": {},
            "provider": {
                "co_name": "Example CO",
                "wallet_name": "Example Wallet",
                "ray_public_key_data": PUBLIC_KEY,
            },
            "auth": {"ssh_user": "ray", "ssh_private_key": str(tmp_path / "id_ed25519")},
        }

        def unexpected_key_generation(cluster_name):
            pytest.fail("A config with embedded public-key data must not generate a keypair")

        monkeypatch.setattr(ResearchCloudNodeProvider, "_ensure_generated_keypair", unexpected_key_generation)
        first = ResearchCloudNodeProvider.bootstrap_config(cluster_config)
        second = ResearchCloudNodeProvider.bootstrap_config(first)

        for result in (first, second):
            assert result["provider"]["ray_public_key_data"] == PUBLIC_KEY
            assert result["auth"]["ssh_private_key"] == str(tmp_path / "id_ed25519")
            assert "ssh_public_key" not in result["auth"]
            provider = ResearchCloudNodeProvider(result["provider"], CLUSTER_NAME)
            assert provider._workspace_creation_options(provider.head_node_type)["optional_parameters"]["public_key"] == (
                PUBLIC_KEY
            )

    def test_rebootstraps_ray_head_autoscaler_config(self):
        config = yaml.safe_load((Path(__file__).parent.parent / "examples/cluster.yaml").read_text())
        bootstrapped = _bootstrap_config(config, no_config_cache=True)
        provider = ResearchCloudNodeProvider(bootstrapped["provider"], bootstrapped["cluster_name"])
        _, config_file = _set_up_config_for_head_node(bootstrapped, provider, no_restart=False)
        with config_file:
            head_config = json.loads(Path(config_file.name).read_text())

        result = _bootstrap_config(head_config, no_config_cache=True)

        assert result["provider"]["ray_public_key_data"] == bootstrapped["provider"]["ray_public_key_data"]
        assert result["auth"]["ssh_private_key"] == "~/ray_bootstrap_key.pem"
        assert "ssh_public_key" not in result["auth"]

    def test_generates_and_reuses_a_keypair_when_auth_has_no_keys(self, tmp_path, monkeypatch):
        """Without any auth.ssh_public_key/ssh_private_key, nothing in Ray
        generates SSH credentials for the "external" provider type -- so
        without this fallback, SRC workspaces would be created with no
        authorized key and nothing could SSH into them (see module/method
        docstrings for the AWS/vSphere precedent this mirrors).
        """
        monkeypatch.setattr(
            "src_ray_provider.node_provider.SSH_KEY_CACHE_DIR", tmp_path / "ssh_keys"
        )
        cluster_config = {
            "cluster_name": CLUSTER_NAME,
            "available_node_types": {},
            "provider": {"co_name": "Example CO", "wallet_name": "Example Wallet"},
        }

        result = ResearchCloudNodeProvider.bootstrap_config(cluster_config)

        private_key_path = Path(result["auth"]["ssh_private_key"])
        public_key_path = tmp_path / "ssh_keys" / CLUSTER_NAME / "id_ed25519.pub"
        assert private_key_path.is_file()
        assert public_key_path.is_file()
        assert "ssh_public_key" not in result["auth"]
        assert result["provider"]["ray_public_key_data"] == public_key_path.read_text(encoding="utf-8").strip()
        assert result["provider"]["ray_public_key_data"].startswith("ssh-ed25519 ")
        private_key = serialization.load_ssh_private_key(private_key_path.read_bytes(), password=None)
        expected_public_key = private_key.public_key().public_bytes(
            serialization.Encoding.OpenSSH, serialization.PublicFormat.OpenSSH
        ).decode("utf-8")
        assert result["provider"]["ray_public_key_data"] == expected_public_key
        provider = ResearchCloudNodeProvider(result["provider"], CLUSTER_NAME)
        assert provider._workspace_creation_options(provider.head_node_type)["optional_parameters"][
            "public_key"
        ] == expected_public_key

        # A second bootstrap_config call (e.g. a repeat `ray up`) must reuse
        # the same keypair rather than generating a new, unrecognized one.
        second_cluster_config = {
            "cluster_name": CLUSTER_NAME,
            "available_node_types": {},
            "provider": {"co_name": "Example CO", "wallet_name": "Example Wallet"},
        }
        second_result = ResearchCloudNodeProvider.bootstrap_config(second_cluster_config)

        assert second_result["auth"]["ssh_private_key"] == str(private_key_path)
        assert second_result["provider"]["ray_public_key_data"] == result["provider"]["ray_public_key_data"]

    def test_rejects_generating_a_keypair_without_a_cluster_name(self):
        cluster_config = {"available_node_types": {}}

        with pytest.raises(ValueError, match="cluster_name.*non-empty string"):
            ResearchCloudNodeProvider.bootstrap_config(cluster_config)

    def test_rejects_non_mapping_auth(self):
        cluster_config = {"cluster_name": CLUSTER_NAME, "available_node_types": {}, "auth": "not-a-mapping"}

        with pytest.raises(ValueError, match="'auth' must be a mapping"):
            ResearchCloudNodeProvider.bootstrap_config(cluster_config)



class TestSanitizeNameComponent:
    def test_replaces_disallowed_characters_with_dashes(self):
        assert sanitize_name_component("my.cluster/name") == "my-cluster-name"

    def test_strips_leading_and_trailing_dashes(self):
        assert sanitize_name_component("  --cluster--  ") == "cluster"

    def test_raises_for_a_value_with_no_valid_characters(self):
        with pytest.raises(ValueError, match="cannot derive"):
            sanitize_name_component("...")


class TestWorkspaceNameFor:
    def test_embeds_cluster_prefix_and_node_type(self):
        provider = ResearchCloudNodeProvider(_provider_config(), CLUSTER_NAME)

        name = provider._workspace_name_for("worker")

        assert name.startswith(f"{CLUSTER_PREFIX}worker-")
        assert len(name) <= 100


class _FakeClient:
    """A minimal stand-in for `ResearchCloudClient` used as an async context manager."""

    def __init__(
        self,
        *,
        co: dict,
        workspaces: list[dict],
        get_by_id: dict[str, dict] | None = None,
        wallet: dict | None = None,
        catalog_item: dict | None = None,
        offering: dict | None = None,
    ):
        self.resolve_co = AsyncMock(return_value=co)
        self.resolve_wallet = AsyncMock(return_value=wallet)
        self.resolve_catalog_item = AsyncMock(return_value=catalog_item)
        self.resolve_offering_and_flavours = AsyncMock(return_value=(offering, None, None))
        self.workspaces = _FakeWorkspacesService(workspaces, get_by_id or {})

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc_info):
        return None


class _FakeWorkspacesService:
    def __init__(self, workspaces: list[dict], get_by_id: dict[str, dict]):
        self.list = AsyncMock(return_value=workspaces)
        self.build_create_payload_from_names = AsyncMock()
        self.create = AsyncMock()
        self.delete = AsyncMock()
        self.pause = AsyncMock()
        self.resume = AsyncMock()
        self._get_by_id = get_by_id

    async def get(self, workspace_id: str) -> dict:
        if workspace_id not in self._get_by_id:
            raise ApiError(404, f"workspaces/{workspace_id}/", {"detail": "not found"})
        return self._get_by_id[workspace_id]


def _provider(**overrides) -> ResearchCloudNodeProvider:
    return ResearchCloudNodeProvider(_provider_config(**overrides), CLUSTER_NAME)


def _patched_from_env(fake_client: _FakeClient):
    return patch("src_ray_provider.node_provider.ResearchCloudClient.from_env", return_value=fake_client)


class TestNumCpuGpuSizing:
    def test_resolves_size_flavour_name_from_num_cpu(self):
        fake_client = _FakeClient(
            co={"id": "co-1"},
            workspaces=[],
            wallet={"budgets": [{"products": ["prod-1"]}]},
            catalog_item={"name": DEFAULT_WORKER_CATALOG_ITEM_NAME},
            offering={
                "flavours": [
                    {"name": "2 Core - 8 GB", "category": "size"},
                    {"name": "4 Core - 16 GB", "category": "size"},
                ]
            },
        )
        config = _provider_config(node_types={"head": {"size_flavour_name": "2 Core - 8 GB"}, "worker": {"num_cpu": 4}})
        with _patched_from_env(fake_client):
            provider = ResearchCloudNodeProvider(config, CLUSTER_NAME)

        assert provider._node_type_configs["worker"]["size_flavour_name"] == "4 Core - 16 GB"
        fake_client.resolve_co.assert_awaited_once_with("Example CO")
        fake_client.resolve_wallet.assert_awaited_once_with("Example Wallet")
        fake_client.resolve_catalog_item.assert_awaited_once()
        fake_client.resolve_offering_and_flavours.assert_awaited_once()

    def test_resolves_size_flavour_name_from_num_gpu_and_gpu_type(self):
        fake_client = _FakeClient(
            co={"id": "co-1"},
            workspaces=[],
            wallet={"budgets": [{"products": ["prod-1"]}]},
            catalog_item={"name": DEFAULT_WORKER_CATALOG_ITEM_NAME},
            offering={"flavours": [{"name": "4 Core - 16 GB - 1x A100", "category": "size"}]},
        )
        config = _provider_config(
            node_types={
                "head": {"size_flavour_name": "2 Core - 8 GB"},
                "worker": {"num_gpu": 1, "gpu_type": "A100"},
            }
        )
        with _patched_from_env(fake_client):
            provider = ResearchCloudNodeProvider(config, CLUSTER_NAME)

        assert provider._node_type_configs["worker"]["size_flavour_name"] == "4 Core - 16 GB - 1x A100"

    def test_does_not_contact_the_api_when_size_flavour_name_is_given_for_every_node_type(self):
        with patch("src_ray_provider.node_provider.ResearchCloudClient.from_env") as mock_from_env:
            _provider()

        mock_from_env.assert_not_called()

    def test_resolves_catalog_item_once_per_distinct_catalog_item(self):
        fake_client = _FakeClient(
            co={"id": "co-1"},
            workspaces=[],
            wallet={"budgets": [{"products": ["prod-1"]}]},
            catalog_item={"name": "Shared Catalog Item"},
            offering={
                "flavours": [
                    {"name": "2 Core - 8 GB", "category": "size"},
                    {"name": "4 Core - 16 GB", "category": "size"},
                ]
            },
        )
        config = _provider_config(
            node_types={
                "head": {"num_cpu": 2, "catalog_item_name": "Shared Catalog Item"},
                "worker": {"num_cpu": 4, "catalog_item_name": "Shared Catalog Item"},
            }
        )
        with _patched_from_env(fake_client):
            ResearchCloudNodeProvider(config, CLUSTER_NAME)

        fake_client.resolve_catalog_item.assert_awaited_once()


def _workspace(
    *,
    id: str,
    status: str,
    name: str,
    catalog_item_name: str | None = None,
    flavor_name: str | None = None,
    ip: str | None = None,
    local_ip: str | None = None,
) -> dict:
    workspace: dict = {
        "id": id,
        "status": status,
        "name": name,
        "meta": {},
        "resource_meta": {},
    }
    if catalog_item_name is not None:
        workspace["meta"]["application_name"] = catalog_item_name
    if flavor_name is not None:
        # Mirrors the real SRC API shape: the catalog size flavour's
        # display name is listed in meta.flavours (category "size"), not
        # resource_meta.flavor_name (an unrelated infrastructure-level
        # slug, e.g. "hpc-1core-8gb-20gb", that node type matching must
        # not rely on).
        workspace["meta"]["flavours"] = [{"category": "size", "name": flavor_name}]
        workspace["resource_meta"]["flavor_name"] = "infra-slug-unrelated-to-catalog-name"
    if ip is not None:
        workspace["resource_meta"]["ip"] = ip
    if local_ip is not None:
        workspace["resource_meta"]["local_ip"] = local_ip
    return workspace


def _worker_workspace(id: str, status: str = "running", name: str | None = None) -> dict:
    return _workspace(
        id=id,
        status=status,
        name=name or f"{CLUSTER_PREFIX}worker-{id}",
        catalog_item_name=DEFAULT_WORKER_CATALOG_ITEM_NAME,
        flavor_name="4 Core - 16 GB",
    )


def _head_workspace(id: str, status: str = "running", name: str | None = None) -> dict:
    return _workspace(
        id=id,
        status=status,
        name=name or f"{CLUSTER_PREFIX}head-{id}",
        catalog_item_name=DEFAULT_HEAD_CATALOG_ITEM_NAME,
        flavor_name="2 Core - 8 GB",
    )

def _autoscaling_head_workspace(id: str, status: str = "running", name: str | None = None) -> dict:
    workspace = _head_workspace(id, status, name)
    workspace["meta"]["application_name"] = DEFAULT_HEAD_CATALOG_ITEM_NAME
    return workspace

class TestNonTerminatedNodes:
    def test_returns_only_non_terminal_workspaces_when_no_tag_filters(self):
        provider = _provider()
        fake_client = _FakeClient(
            co={"id": "co-1"},
            workspaces=[
                _worker_workspace("ws-running", status="running"),
                _worker_workspace("ws-deleted", status="deleted"),
            ],
        )

        with _patched_from_env(fake_client):
            assert provider.non_terminated_nodes({}) == ["ws-running"]

    @pytest.mark.parametrize("reuse", [False, True])
    def test_discovery_deletes_failed_cluster_workspaces(self, reuse):
        provider = _provider(resume_paused_workspaces=reuse)
        failed = _worker_workspace("ws-failed", status="failed")
        unrelated = _worker_workspace("other-failed", status="failed", name="other-cluster-worker")
        fake_client = _FakeClient(co={"id": "co-1"}, workspaces=[failed, unrelated])

        with _patched_from_env(fake_client):
            assert provider.non_terminated_nodes({}) == []

        fake_client.workspaces.delete.assert_awaited_once_with("ws-failed")
        fake_client.workspaces.pause.assert_not_awaited()

    @pytest.mark.parametrize("reuse", [False, True])
    def test_refresh_tracks_manually_paused_and_resumed_worker(self, reuse):
        provider = _provider(resume_paused_workspaces=reuse)
        running = _worker_workspace("ws-worker")
        running["resource_meta"]["local_ip"] = "10.0.0.11"
        pausing = {**running, "status": "pausing"}
        paused = {**running, "status": "paused"}
        resuming = {**running, "status": "resuming"}
        fake_client = _FakeClient(co={"id": "co-1"}, workspaces=[])
        fake_client.workspaces.list.side_effect = [[running], [pausing], [paused], [resuming], [running]]

        with _patched_from_env(fake_client):
            assert provider.non_terminated_nodes({}) == ["ws-worker"]
            assert provider.is_running("ws-worker")
            assert provider.internal_ip("ws-worker") == "10.0.0.11"
            for status in ("pausing", "paused"):
                assert provider.non_terminated_nodes({TAG_RAY_NODE_KIND: NODE_KIND_WORKER}) == [], status
                assert provider.is_terminated("ws-worker"), status
                assert not provider.is_running("ws-worker"), status
                assert provider.internal_ip("ws-worker") is None, status
            assert provider.non_terminated_nodes({}) == ["ws-worker"]
            assert not provider.is_terminated("ws-worker")
            assert not provider.is_running("ws-worker")
            assert provider.internal_ip("ws-worker") is None
            assert provider.non_terminated_nodes({}) == ["ws-worker"]
            assert provider.is_running("ws-worker")
            assert provider.internal_ip("ws-worker") == "10.0.0.11"

    @pytest.mark.parametrize("min_workers,demand", [(1, []), (0, [{"CPU": 2}])])
    @pytest.mark.parametrize("status", ["pausing", "paused"])
    def test_paused_worker_does_not_satisfy_autoscaler_capacity(self, min_workers, demand, status):
        provider = _provider()
        head = _head_workspace("ws-head")
        head["resource_meta"]["local_ip"] = "10.0.0.10"
        worker = _worker_workspace("ws-worker", status=status)
        fake_client = _FakeClient(co={"id": "co-1"}, workspaces=[head, worker])
        node_types = {
            "head": {"min_workers": 0, "max_workers": 0, "resources": {}},
            "worker": {"min_workers": min_workers, "max_workers": 6, "resources": {"CPU": 2}},
        }

        with _patched_from_env(fake_client):
            nodes = provider.non_terminated_nodes({})
            scheduler = ResourceDemandScheduler(provider, node_types, 6, "head", 1)
            launches, unfulfilled = scheduler.get_nodes_to_launch(
                nodes, {}, demand, {"10.0.0.10": {}}, [],
                {"10.0.0.10": {}}, [], NodeAvailabilitySummary({}),
            )

        assert nodes == ["ws-head"]
        assert launches == {"worker": 1}
        assert unfulfilled == []

    def test_excludes_workspaces_belonging_to_a_different_cluster(self):
        provider = _provider()
        fake_client = _FakeClient(
            co={"id": "co-1"},
            workspaces=[
                _worker_workspace("ws-ours"),
                _worker_workspace("ws-other-cluster", name="ray-other-cluster-worker-1"),
            ],
        )

        with _patched_from_env(fake_client):
            assert provider.non_terminated_nodes({}) == ["ws-ours"]

    def test_filters_by_derived_node_type_tag(self):
        provider = _provider()
        fake_client = _FakeClient(
            co={"id": "co-1"},
            workspaces=[_worker_workspace("ws-worker"), _head_workspace("ws-head")],
        )

        with _patched_from_env(fake_client):
            result = provider.non_terminated_nodes({TAG_RAY_USER_NODE_TYPE: "worker"})

        assert result == ["ws-worker"]

    def test_filters_by_derived_node_kind_tag(self):
        provider = _provider()
        fake_client = _FakeClient(
            co={"id": "co-1"},
            workspaces=[_worker_workspace("ws-worker"), _head_workspace("ws-head")],
        )

        with _patched_from_env(fake_client):
            result = provider.non_terminated_nodes({TAG_RAY_NODE_KIND: NODE_KIND_HEAD})

        assert result == ["ws-head"]

    def test_filters_by_derived_cluster_name_tag(self):
        provider = _provider()
        fake_client = _FakeClient(co={"id": "co-1"}, workspaces=[_worker_workspace("ws-worker")])

        with _patched_from_env(fake_client):
            matching = provider.non_terminated_nodes({TAG_RAY_CLUSTER_NAME: CLUSTER_NAME})
            non_matching = provider.non_terminated_nodes({TAG_RAY_CLUSTER_NAME: "some-other-cluster"})

        assert matching == ["ws-worker"]
        assert non_matching == []

    def test_tag_filters_exclude_workspaces_whose_flavour_does_not_match_any_node_type(self):
        provider = _provider()
        fake_client = _FakeClient(
            co={"id": "co-1"},
            workspaces=[
                _workspace(
                    id="ws-unknown-flavour",
                    status="running",
                    name=f"{CLUSTER_PREFIX}worker-unknown",
                    catalog_item_name=DEFAULT_WORKER_CATALOG_ITEM_NAME,
                    flavor_name="some-unconfigured-flavour",
                )
            ],
        )

        with _patched_from_env(fake_client):
            assert provider.non_terminated_nodes({TAG_RAY_USER_NODE_TYPE: "worker"}) == []

    def test_tag_filters_match_cached_mutable_tags(self):
        provider = _provider()
        fake_client = _FakeClient(co={"id": "co-1"}, workspaces=[_head_workspace("ws-head")])
        provider._node_tag_cache.update("ws-head", {"ray-node-status": "uninitialized"})
        head_filter = {TAG_RAY_NODE_KIND: NODE_KIND_HEAD}

        with _patched_from_env(fake_client):
            assert provider.non_terminated_nodes({**head_filter, "ray-node-status": "uninitialized"}) == ["ws-head"]
            assert provider.non_terminated_nodes({**head_filter, "ray-node-status": "up-to-date"}) == []
            provider.set_node_tags("ws-head", {"ray-node-status": "up-to-date"})
            assert provider.non_terminated_nodes({**head_filter, "ray-node-status": "up-to-date"}) == ["ws-head"]


class TestExplicitHeadWorkspace:
    def test_discovers_head_by_id_and_workers_by_name_with_tag_filters(self):
        provider = _provider(head_workspace_id="ws-head")
        head = _head_workspace("ws-head", name="ray head autoscaling")
        head["resource_meta"]["local_ip"] = "10.10.10.103"
        worker = _worker_workspace("ws-worker")
        other = _worker_workspace("ws-other", name="unrelated")
        fake_client = _FakeClient(co={"id": "co-1"}, workspaces=[head, worker, other])

        with _patched_from_env(fake_client):
            assert provider.non_terminated_nodes({}) == ["ws-head", "ws-worker"]
            assert provider.non_terminated_nodes({TAG_RAY_NODE_KIND: NODE_KIND_HEAD}) == ["ws-head"]
            assert provider.non_terminated_nodes({TAG_RAY_USER_NODE_TYPE: "head"}) == ["ws-head"]
            assert provider.non_terminated_nodes({TAG_RAY_CLUSTER_NAME: CLUSTER_NAME}) == ["ws-head", "ws-worker"]
            assert provider.non_terminated_nodes({TAG_RAY_NODE_KIND: NODE_KIND_WORKER}) == ["ws-worker"]
            assert provider.node_tags("ws-head") == {
                TAG_RAY_CLUSTER_NAME: CLUSTER_NAME,
                TAG_RAY_NODE_KIND: NODE_KIND_HEAD,
                TAG_RAY_USER_NODE_TYPE: "head",
            }
            assert provider.internal_ip("ws-head") == "10.10.10.103"

        fake_client.workspaces.list.assert_awaited_with(
            co_id="co-1", catalog_item_name="", application_type="Compute"
        )

    def test_head_resources_are_counted_and_only_worker_is_requested(self):
        provider = _provider(head_workspace_id="ws-head")
        head = _head_workspace("ws-head", name="ray head autoscaling")
        head["resource_meta"]["local_ip"] = "10.10.10.103"
        fake_client = _FakeClient(co={"id": "co-1"}, workspaces=[head])
        node_types = {
            "head": {"min_workers": 0, "max_workers": 0, "resources": {}},
            "worker": {"min_workers": 0, "max_workers": 6, "resources": {"CPU": 2}},
        }

        with _patched_from_env(fake_client):
            nodes = provider.non_terminated_nodes({})
            scheduler = ResourceDemandScheduler(provider, node_types, 6, "head", 1)
            launches, unfulfilled = scheduler.get_nodes_to_launch(
                nodes, {}, [{"CPU": 0.5}] * 3, {"10.10.10.103": {}},
                [], {"10.10.10.103": {}}, [], NodeAvailabilitySummary({}),
            )

        assert launches == {"worker": 1}
        assert unfulfilled == []

    def test_matching_name_is_not_reported_twice_and_derived_tags_override_cache(self):
        provider = _provider(head_workspace_id="ws-head")
        fake_client = _FakeClient(co={"id": "co-1"}, workspaces=[_head_workspace("ws-head")])
        with _patched_from_env(fake_client):
            provider.set_node_tags("ws-head", {TAG_RAY_NODE_KIND: NODE_KIND_WORKER, TAG_RAY_USER_NODE_TYPE: "worker"})
            assert provider.non_terminated_nodes({TAG_RAY_NODE_KIND: NODE_KIND_HEAD}) == ["ws-head"]
            assert provider.node_tags("ws-head")[TAG_RAY_NODE_KIND] == NODE_KIND_HEAD
            assert provider.node_tags("ws-head")[TAG_RAY_USER_NODE_TYPE] == "head"

    def test_missing_or_inaccessible_head_fails_instead_of_launching_a_replacement(self):
        provider = _provider(head_workspace_id="missing")
        fake_client = _FakeClient(co={"id": "co-1"}, workspaces=[_worker_workspace("ws-worker")])
        with _patched_from_env(fake_client), pytest.raises(ValueError, match="missing.*not found.*CO"):
            provider.non_terminated_nodes({})

    def test_terminal_head_fails(self):
        provider = _provider(head_workspace_id="ws-head")
        fake_client = _FakeClient(
            co={"id": "co-1"}, workspaces=[_head_workspace("ws-head", status="deleted", name="manual")]
        )
        with _patched_from_env(fake_client), pytest.raises(ValueError, match="ws-head.*terminal.*deleted"):
            provider.non_terminated_nodes({})

    @pytest.mark.parametrize(
        "head",
        [
            _worker_workspace("ws-head", name="manual"),
            _workspace(id="ws-head", status="running", name="manual"),
            _workspace(
                id="ws-head", status="running", name="manual",
                catalog_item_name=DEFAULT_HEAD_CATALOG_ITEM_NAME, flavor_name="wrong flavour",
            ),
        ],
    )
    def test_mismatched_or_missing_head_metadata_fails(self, head):
        provider = _provider(head_workspace_id="ws-head")
        fake_client = _FakeClient(co={"id": "co-1"}, workspaces=[head])
        with _patched_from_env(fake_client), pytest.raises(ValueError, match="ws-head.*do not match.*head"):
            provider.non_terminated_nodes({})

    def test_another_active_head_in_the_cluster_is_an_error(self):
        provider = _provider(head_workspace_id="manual")
        fake_client = _FakeClient(
            co={"id": "co-1"},
            workspaces=[_head_workspace("manual", name="manual"), _head_workspace("duplicate")],
        )
        with _patched_from_env(fake_client), pytest.raises(ValueError, match="duplicate.*also resolves.*manual"):
            provider.non_terminated_nodes({})

    def test_terminal_or_unrelated_head_does_not_conflict(self):
        provider = _provider(head_workspace_id="manual")
        fake_client = _FakeClient(
            co={"id": "co-1"},
            workspaces=[
                _head_workspace("manual", name="manual"),
                _head_workspace("old", status="deleted"),
                _head_workspace("other", name="unrelated"),
            ],
        )
        with _patched_from_env(fake_client):
            assert provider.non_terminated_nodes({}) == ["manual"]

    def test_identity_validation_also_applies_to_direct_tag_lookup(self):
        provider = _provider(head_workspace_id="ws-head")
        fake_client = _FakeClient(
            co={"id": "co-1"}, workspaces=[], get_by_id={"ws-head": _worker_workspace("ws-head", name="manual")}
        )
        with _patched_from_env(fake_client), pytest.raises(ValueError, match="ws-head.*do not match"):
            provider.node_tags("ws-head")


class TestNodeTags:
    def test_returns_derived_tags_for_a_cached_head_workspace(self):
        provider = _provider()
        fake_client = _FakeClient(co={"id": "co-1"}, workspaces=[_head_workspace("ws-1")])

        with _patched_from_env(fake_client):
            provider.non_terminated_nodes({})
            assert provider.node_tags("ws-1") == {
                TAG_RAY_CLUSTER_NAME: CLUSTER_NAME,
                TAG_RAY_USER_NODE_TYPE: "head",
                TAG_RAY_NODE_KIND: NODE_KIND_HEAD,
            }

    def test_returns_derived_tags_for_a_cached_worker_workspace(self):
        provider = _provider()
        fake_client = _FakeClient(co={"id": "co-1"}, workspaces=[_worker_workspace("ws-1")])

        with _patched_from_env(fake_client):
            provider.non_terminated_nodes({})
            assert provider.node_tags("ws-1") == {
                TAG_RAY_CLUSTER_NAME: CLUSTER_NAME,
                TAG_RAY_USER_NODE_TYPE: "worker",
                TAG_RAY_NODE_KIND: NODE_KIND_WORKER,
            }

    def test_returns_only_cluster_name_tag_when_flavour_does_not_match_any_node_type(self):
        provider = _provider()
        workspace = _workspace(
            id="ws-1",
            status="running",
            name=f"{CLUSTER_PREFIX}worker-1",
            catalog_item_name=DEFAULT_WORKER_CATALOG_ITEM_NAME,
            flavor_name="some-unconfigured-flavour",
        )
        fake_client = _FakeClient(co={"id": "co-1"}, workspaces=[workspace])

        with _patched_from_env(fake_client):
            provider.non_terminated_nodes({})
            assert provider.node_tags("ws-1") == {TAG_RAY_CLUSTER_NAME: CLUSTER_NAME}

    def test_returns_empty_dict_for_a_workspace_that_no_longer_exists(self):
        provider = _provider()
        fake_client = _FakeClient(co={"id": "co-1"}, workspaces=[], get_by_id={})

        with _patched_from_env(fake_client):
            assert provider.node_tags("ws-missing") == {}


class TestNodeTagCache:
    """Covers persisting mutable Ray tags that SRC cannot update."""

    @pytest.mark.parametrize("new_tags", [{"new": "value"}, {}])
    def test_replace_updates_one_node_in_one_write(self, new_tags):
        provider = _provider()
        cache = provider._node_tag_cache
        cache.update("ws-1", {"old": "value"})
        cache.update("ws-2", {"other": "value"})

        with patch("src_ray_provider.node_tags._write_json_object", wraps=_write_json_object) as write:
            cache.replace("ws-1", new_tags)

        assert write.call_count == 1
        assert cache.get("ws-1") == new_tags
        assert cache.get("ws-2") == {"other": "value"}

    def test_set_node_tags_persists_and_is_merged_into_node_tags(self):
        provider = _provider()
        fake_client = _FakeClient(co={"id": "co-1"}, workspaces=[_head_workspace("ws-1")])

        with _patched_from_env(fake_client):
            provider.non_terminated_nodes({})
            provider.set_node_tags("ws-1", {"mutable-test-tag": "value"})

            assert provider.node_tags("ws-1") == {
                TAG_RAY_CLUSTER_NAME: CLUSTER_NAME,
                TAG_RAY_USER_NODE_TYPE: "head",
                TAG_RAY_NODE_KIND: NODE_KIND_HEAD,
                "mutable-test-tag": "value",
            }

    def test_derived_identity_tags_win_over_a_stale_cached_value(self):
        provider = _provider()
        fake_client = _FakeClient(co={"id": "co-1"}, workspaces=[_head_workspace("ws-1")])

        with _patched_from_env(fake_client):
            provider.non_terminated_nodes({})
            # A cached write can never override a derived identity tag, even
            # if a caller tried to set a conflicting value for it.
            provider.set_node_tags("ws-1", {TAG_RAY_USER_NODE_TYPE: "worker"})

            assert provider.node_tags("ws-1")[TAG_RAY_USER_NODE_TYPE] == "head"

    def test_cached_tags_survive_a_new_provider_instance_for_the_same_cluster(self):
        """Simulates a separate `ray` command invocation (e.g. a later `ray
        up`) reusing the same local cache file on the same machine.
        """
        workspace = _head_workspace("ws-1")
        fake_client = _FakeClient(co={"id": "co-1"}, workspaces=[workspace], get_by_id={"ws-1": workspace})

        provider_a = _provider()
        with _patched_from_env(fake_client):
            provider_a.non_terminated_nodes({})
            provider_a.set_node_tags("ws-1", {"mutable-test-tag": "value"})

        provider_b = _provider()
        with _patched_from_env(fake_client):
            assert provider_b.node_tags("ws-1")["mutable-test-tag"] == "value"

    def test_create_node_stores_immutable_launch_tags_in_description(self):
        provider = _provider()
        created_workspace = _head_workspace("ws-1")
        fake_client = _FakeClient(
            co={"id": "co-1"}, workspaces=[created_workspace], get_by_id={"ws-1": created_workspace}
        )
        fake_client.workspaces.build_create_payload_from_names.side_effect = (
            lambda **kwargs: SimpleNamespace(
                payload={"name": kwargs["workspace_name"], "description": kwargs["description"]}
            )
        )

        async def create_workspace(payload):
            created_workspace["description"] = payload["description"]
            return created_workspace.copy()

        fake_client.workspaces.create.side_effect = create_workspace
        tags = {
            TAG_RAY_USER_NODE_TYPE: "head",
            TAG_RAY_NODE_KIND: NODE_KIND_HEAD,
            TAG_RAY_LAUNCH_CONFIG: "hash-abc",
            "mutable-test-tag": "mutable",
        }

        with _patched_from_env(fake_client):
            provider.create_node({}, tags, 1)
            assert provider.node_tags("ws-1")[TAG_RAY_LAUNCH_CONFIG] == "hash-abc"
            assert provider.node_tags("ws-1")["mutable-test-tag"] == "mutable"

        assert created_workspace["description"] == (
            'src-ray-provider-tags:v1:{"ray-launch-config":"hash-abc"}'
        )
        assert TAG_RAY_LAUNCH_CONFIG not in provider._node_tag_cache.get("ws-1")
        assert provider._node_tag_cache.get("ws-1")["mutable-test-tag"] == "mutable"

        # A separate provider instance can recover the launch tag from the
        # workspace response without sharing the local mutable-tag cache.
        provider_b = _provider()
        with _patched_from_env(fake_client):
            assert provider_b.non_terminated_nodes({TAG_RAY_LAUNCH_CONFIG: "hash-abc"}) == ["ws-1"]
            assert provider_b.node_tags("ws-1")[TAG_RAY_LAUNCH_CONFIG] == "hash-abc"

    def test_terminate_node_discards_its_cached_tags(self):
        provider = _provider()
        workspace = _head_workspace("ws-1")
        fake_client = _FakeClient(co={"id": "co-1"}, workspaces=[workspace], get_by_id={"ws-1": workspace})

        with _patched_from_env(fake_client):
            provider.non_terminated_nodes({})
            provider.set_node_tags("ws-1", {"mutable-test-tag": "value"})
            provider.terminate_node("ws-1")

        fake_client_after = _FakeClient(co={"id": "co-1"}, workspaces=[], get_by_id={})
        with _patched_from_env(fake_client_after):
            assert provider.node_tags("ws-1") == {}


class TestNodeAddresses:
    @pytest.mark.parametrize("status", ["creating", "resuming", "updating"])
    def test_non_running_workspace_stays_discoverable_but_has_no_addresses(self, status):
        provider = _provider()
        workspace = _worker_workspace("ws-1", status=status)
        workspace["resource_meta"].update({"ip": "145.38.195.241", "local_ip": "10.10.10.93"})
        fake_client = _FakeClient(
            co={"id": "co-1"},
            workspaces=[workspace],
            get_by_id={"ws-1": workspace},
        )

        with _patched_from_env(fake_client):
            assert provider.non_terminated_nodes({}) == ["ws-1"]
            assert provider.is_terminated("ws-1") is False
            assert provider.external_ip("ws-1") is None
            assert provider.internal_ip("ws-1") is None

    def test_ip_poll_refreshes_workspace_until_it_is_running(self):
        provider = _provider()
        creating = _worker_workspace("ws-1", status="creating")
        creating["resource_meta"].update({"ip": "145.38.195.241", "local_ip": "10.10.10.93"})
        running = {**creating, "status": "running"}
        fake_client = _FakeClient(
            co={"id": "co-1"},
            workspaces=[creating],
            get_by_id={"ws-1": creating},
        )

        with _patched_from_env(fake_client):
            assert provider.non_terminated_nodes({}) == ["ws-1"]
            assert provider.internal_ip("ws-1") is None

            fake_client.workspaces._get_by_id["ws-1"] = running
            assert provider.internal_ip("ws-1") == "10.10.10.93"
            assert provider.external_ip("ws-1") == "145.38.195.241"

    def test_returns_public_and_private_addresses_from_resource_metadata(self):
        provider = _provider()
        workspace = _worker_workspace("ws-1")
        workspace["resource_meta"].update({"ip": "145.38.195.241", "local_ip": "10.10.10.93"})
        fake_client = _FakeClient(co={"id": "co-1"}, workspaces=[], get_by_id={"ws-1": workspace})

        with _patched_from_env(fake_client):
            assert provider.external_ip("ws-1") == "145.38.195.241"
            assert provider.internal_ip("ws-1") == "10.10.10.93"

    def test_returns_empty_string_when_addresses_are_not_assigned(self):
        provider = _provider()
        fake_client = _FakeClient(
            co={"id": "co-1"},
            workspaces=[],
            get_by_id={"ws-1": _worker_workspace("ws-1")},
        )

        with _patched_from_env(fake_client):
            assert provider.external_ip("ws-1") is None
            assert provider.internal_ip("ws-1") is None

    def test_returns_none_for_a_missing_workspace(self):
        provider = _provider()
        fake_client = _FakeClient(co={"id": "co-1"}, workspaces=[], get_by_id={})

        with _patched_from_env(fake_client):
            assert provider.external_ip("missing") is None
            assert provider.internal_ip("missing") is None 


class TestCreateNode:
    @pytest.mark.parametrize("separate_provider", [False, True])
    def test_discovery_cannot_observe_workspace_before_create_returns(self, separate_provider):
        provider = _provider()
        discovery_provider = _provider() if separate_provider else provider
        workspaces = []
        fake_client = _FakeClient(co={"id": "co-1"}, workspaces=workspaces)
        fake_client.workspaces.build_create_payload_from_names.side_effect = (
            lambda **kwargs: SimpleNamespace(
                payload={"name": kwargs["workspace_name"], "description": kwargs["description"]}
            )
        )
        workspace_visible = threading.Event()
        continue_submission = threading.Event()
        discovery_started = threading.Event()

        async def create_workspace(payload):
            workspace = _worker_workspace("ws-1", status="running", name=payload["name"])
            workspace["description"] = payload["description"]
            workspaces.append(workspace)
            workspace_visible.set()
            if not continue_submission.wait(timeout=10):
                raise TimeoutError("test did not release workspace submission")
            return workspace.copy()

        fake_client.workspaces.create.side_effect = create_workspace
        config = {"auth": {}, "available_node_types": {"worker": {"node_config": {}}}}
        tags = {
            TAG_RAY_USER_NODE_TYPE: "worker",
            TAG_RAY_NODE_KIND: NODE_KIND_WORKER,
            TAG_RAY_LAUNCH_CONFIG: hash_launch_conf({}, config["auth"]),
        }
        autoscaler = SimpleNamespace(
            provider=discovery_provider,
            disable_launch_config_check=False,
            available_node_types=config["available_node_types"],
            config=config,
        )

        def discover():
            discovery_started.set()
            return {
                node_id: StandardAutoscaler.launch_config_ok(autoscaler, node_id)
                for node_id in discovery_provider.non_terminated_nodes({})
            }

        with _patched_from_env(fake_client), ThreadPoolExecutor(max_workers=2) as executor:
            creation = executor.submit(provider.create_node_with_resources_and_labels, {}, tags, 1, {}, {})
            try:
                assert workspace_visible.wait(timeout=10)
                discovery = executor.submit(discover)
                assert discovery_started.wait(timeout=10)
                try:
                    observed = discovery.result(timeout=0.2)
                except FutureTimeoutError:
                    observed = None
                if observed is not None:
                    assert all(observed.values()), f"discovery saw an outdated worker: {observed}"
            finally:
                continue_submission.set()
                created = creation.result(timeout=10)

            assert set(created) == {"ws-1"}
            assert discovery.result(timeout=10) == {"ws-1": True}

    @pytest.mark.parametrize("blocked_workspace_id", ["ws-1", "ws-2"])
    def test_discovered_workers_have_valid_launch_config_during_creation(self, blocked_workspace_id):
        provider = _provider()
        workspaces = []
        fake_client = _FakeClient(co={"id": "co-1"}, workspaces=workspaces)
        fake_client.workspaces.build_create_payload_from_names.side_effect = (
            lambda **kwargs: SimpleNamespace(
                payload={"name": kwargs["workspace_name"], "description": kwargs["description"]}
            )
        )
        creation_blocked = threading.Event()
        continue_creation = threading.Event()

        async def create_workspace(payload):
            workspace = _worker_workspace(f"ws-{len(workspaces) + 1}", status="creating", name=payload["name"])
            workspace["description"] = payload["description"]
            workspaces.append(workspace)
            return workspace.copy()

        async def get_workspace(workspace_id):
            if workspace_id == blocked_workspace_id:
                creation_blocked.set()
                if not continue_creation.wait(timeout=10):
                    raise TimeoutError("test did not release workspace creation")
            workspace = next(workspace for workspace in workspaces if workspace["id"] == workspace_id)
            workspace["status"] = "running"
            return workspace.copy()

        fake_client.workspaces.create.side_effect = create_workspace
        fake_client.workspaces.get = AsyncMock(side_effect=get_workspace)
        config = {"auth": {}, "available_node_types": {"worker": {"node_config": {}}}}
        launch_hash = hash_launch_conf({}, config["auth"])
        tags = {
            TAG_RAY_USER_NODE_TYPE: "worker",
            TAG_RAY_NODE_KIND: NODE_KIND_WORKER,
            TAG_RAY_LAUNCH_CONFIG: launch_hash,
        }
        autoscaler = SimpleNamespace(
            provider=provider,
            disable_launch_config_check=False,
            available_node_types=config["available_node_types"],
            config=config,
        )

        with (
            _patched_from_env(fake_client),
            patch("src_ray_provider.node_provider.asyncio.sleep", new_callable=AsyncMock),
            ThreadPoolExecutor(max_workers=1) as executor,
        ):
            creation = executor.submit(provider.create_node_with_resources_and_labels, {}, tags, 2, {}, {})
            try:
                assert creation_blocked.wait(timeout=10), "workspace creation did not reach the expected point"
                assert not creation.done()
                discovered = provider.non_terminated_nodes({})
                assert set(discovered) == ({"ws-1"} if blocked_workspace_id == "ws-1" else {"ws-1", "ws-2"})
                outdated = [
                    node_id for node_id in discovered
                    if not StandardAutoscaler.launch_config_ok(autoscaler, node_id)
                ]
                assert not outdated, f"Ray considers these workers outdated during creation: {outdated}"
            finally:
                continue_creation.set()
                created = creation.result(timeout=10)

            assert set(created) == {"ws-1", "ws-2"}
            assert set(provider.non_terminated_nodes({})) == set(created)
            for node_id in created:
                assert StandardAutoscaler.launch_config_ok(autoscaler, node_id)

    def test_delegates_to_create_node_with_resources_and_labels(self):
        """``ray up``'s head-node bootstrap calls ``create_node`` directly
        (see ``ray.autoscaler._private.commands.get_or_create_head_node``),
        bypassing ``create_node_with_resources_and_labels``.
        """
        provider = _provider()
        fake_client = _FakeClient(co={"id": "co-1"}, workspaces=[])
        fake_client.workspaces.build_create_payload_from_names.side_effect = (
            lambda **kwargs: SimpleNamespace(payload={"name": kwargs["workspace_name"]})
        )
        fake_client.workspaces.create.side_effect = [
            {"id": "ws-1", "name": "node-1", "status": "running"},
        ]
        tags = {
            TAG_RAY_CLUSTER_NAME: CLUSTER_NAME,
            TAG_RAY_USER_NODE_TYPE: "worker",
            TAG_RAY_NODE_KIND: NODE_KIND_WORKER,
        }

        with _patched_from_env(fake_client):
            result = provider.create_node({}, tags, 1)

        assert result == {"ws-1": {"id": "ws-1", "name": "node-1", "status": "running"}}
        assert fake_client.workspaces.build_create_payload_from_names.await_args.kwargs[
            "optional_parameters"
        ] == EXPECTED_OPTIONAL_PARAMETERS

    @pytest.mark.parametrize(("node_type", "node_kind"), [("head", NODE_KIND_HEAD), ("worker", NODE_KIND_WORKER)])
    @pytest.mark.parametrize(("override", "expected"), [(None, ""), ("serve,tune", "serve,tune")])
    def test_packages_reach_workspace_payload(self, node_type, node_kind, override, expected):
        node_types = {
            "head": {"size_flavour_name": "2 Core - 8 GB"},
            "worker": {"size_flavour_name": "4 Core - 16 GB"},
        }
        if override is not None:
            node_types[node_type]["ray_packages"] = override
        provider = _provider(node_types=node_types)
        client = _FakeClient(co={"id": "co-1"}, workspaces=[])
        client.workspaces.build_create_payload_from_names.side_effect = (
            lambda **kwargs: SimpleNamespace(payload={"name": kwargs["workspace_name"]})
        )
        client.workspaces.create.return_value = {"id": "ws-1", "name": "node-1", "status": "running"}

        with _patched_from_env(client):
            provider.create_node({}, {TAG_RAY_USER_NODE_TYPE: node_type, TAG_RAY_NODE_KIND: node_kind}, 1)

        assert client.workspaces.build_create_payload_from_names.await_args.kwargs["optional_parameters"][
            "packages"
        ] == expected

    def test_creates_head_node_without_a_cluster_name_tag(self):
        """Neither ``ray.autoscaler._private.commands.get_or_create_head_node``
        nor ``ray.autoscaler._private.node_launcher`` ever put
        ``TAG_RAY_CLUSTER_NAME`` into the tags passed to ``create_node``: every
        built-in provider treats the cluster name as always being
        ``self.cluster_name`` instead of expecting callers to supply it, and
        this provider must do the same.
        """
        provider = _provider()
        fake_client = _FakeClient(co={"id": "co-1"}, workspaces=[])
        fake_client.workspaces.build_create_payload_from_names.side_effect = (
            lambda **kwargs: SimpleNamespace(payload={"name": kwargs["workspace_name"]})
        )
        fake_client.workspaces.create.side_effect = [
            {"id": "ws-1", "name": "node-1", "status": "running"},
        ]
        tags = {
            TAG_RAY_USER_NODE_TYPE: "head",
            TAG_RAY_NODE_KIND: NODE_KIND_HEAD,
        }

        with _patched_from_env(fake_client):
            result = provider.create_node({}, tags, 1)

        assert result == {"ws-1": {"id": "ws-1", "name": "node-1", "status": "running"}}

    def test_waits_for_workspace_to_reach_running_state(self):
        provider = _provider(workspace_creation_timeout=30)
        creating = {"id": "ws-1", "name": "node-1", "status": "creating"}
        pending = {"id": "ws-1", "name": "node-1", "status": "pending"}
        running = {"id": "ws-1", "name": "node-1", "status": "running"}
        fake_client = _FakeClient(co={"id": "co-1"}, workspaces=[], get_by_id={})
        fake_client.workspaces.build_create_payload_from_names.side_effect = (
            lambda **kwargs: SimpleNamespace(
                payload={"name": kwargs["workspace_name"], "description": kwargs["description"]}
            )
        )
        fake_client.workspaces.create.return_value = creating
        fake_client.workspaces.get = AsyncMock(side_effect=[creating, pending, running])
        tags = {
            TAG_RAY_USER_NODE_TYPE: "head",
            TAG_RAY_NODE_KIND: NODE_KIND_HEAD,
        }

        with (
            _patched_from_env(fake_client),
            patch("src_ray_provider.node_provider.asyncio.sleep", new_callable=AsyncMock) as sleep,
        ):
            result = provider.create_node({}, tags, 1)

        assert result == {"ws-1": running}
        assert fake_client.workspaces.get.await_count == 3
        assert sleep.await_count == 3

    def test_workspace_creation_wait_raises_after_configured_timeout(self):
        provider = _provider(workspace_creation_timeout=5)
        creating = {"id": "ws-1", "name": "node-1", "status": "creating"}
        clock = SimpleNamespace(now=0.0)
        fake_loop = SimpleNamespace(time=lambda: clock.now)
        fake_client = _FakeClient(co={"id": "co-1"}, workspaces=[], get_by_id={})
        fake_client.workspaces.build_create_payload_from_names.side_effect = (
            lambda **kwargs: SimpleNamespace(
                payload={"name": kwargs["workspace_name"], "description": kwargs["description"]}
            )
        )
        fake_client.workspaces.create.return_value = creating
        fake_client.workspaces.get = AsyncMock(return_value=creating)
        tags = {
            TAG_RAY_USER_NODE_TYPE: "head",
            TAG_RAY_NODE_KIND: NODE_KIND_HEAD,
            TAG_RAY_LAUNCH_CONFIG: "launch-hash",
        }

        async def advance_clock(seconds):
            clock.now += seconds

        with (
            _patched_from_env(fake_client),
            patch("src_ray_provider.node_provider.asyncio.get_running_loop", return_value=fake_loop),
            patch("src_ray_provider.node_provider.asyncio.sleep", side_effect=advance_clock),
            pytest.raises(TimeoutError, match="did not reach 'running' state for 5 seconds"),
        ):
            provider.create_node({}, tags, 1)

        assert fake_client.workspaces.get.await_count == 1
        assert TAG_RAY_LAUNCH_CONFIG not in provider._node_tag_cache.get("ws-1")
        assert fake_client.workspaces.build_create_payload_from_names.await_args.kwargs["description"] == (
            'src-ray-provider-tags:v1:{"ray-launch-config":"launch-hash"}'
        )

    def test_creates_requested_count_sequentially_in_one_client_session(self):
        provider = _provider()
        fake_client = _FakeClient(co={"id": "co-1"}, workspaces=[])
        fake_client.workspaces.build_create_payload_from_names.side_effect = (
            lambda **kwargs: SimpleNamespace(payload={"name": kwargs["workspace_name"]})
        )
        fake_client.workspaces.create.side_effect = [
            {"id": "ws-1", "name": "node-1", "status": "running"},
            {"id": "ws-2", "name": "node-2", "status": "running"},
        ]
        tags = {
            TAG_RAY_CLUSTER_NAME: CLUSTER_NAME,
            TAG_RAY_USER_NODE_TYPE: "worker",
            TAG_RAY_NODE_KIND: NODE_KIND_WORKER,
        }

        with _patched_from_env(fake_client) as from_env:
            result = provider.create_node_with_resources_and_labels(
                {}, tags, 2, {"CPU": 4}, {"purpose": "test"}
            )

        assert list(result) == ["ws-1", "ws-2"]
        assert [
            call.kwargs["workspace_name"]
            for call in fake_client.workspaces.build_create_payload_from_names.await_args_list
        ] == [
            call.args[0]["name"]
            for call in fake_client.workspaces.create.await_args_list
        ]
        assert all(
            call.kwargs["size_flavour_name"] == "4 Core - 16 GB" and call.kwargs["use_private_network"] is True
            for call in fake_client.workspaces.build_create_payload_from_names.await_args_list
        )
        from_env.assert_called_once_with()

    def test_continues_after_an_api_rejection_and_returns_partial_success(self):
        provider = _provider()
        fake_client = _FakeClient(co={"id": "co-1"}, workspaces=[])
        fake_client.workspaces.build_create_payload_from_names.side_effect = (
            lambda **kwargs: SimpleNamespace(payload={"name": kwargs["workspace_name"]})
        )
        fake_client.workspaces.create.side_effect = [
            ApiError(400, "workspaces/", {"detail": "invalid"}),
            {"id": "ws-2", "name": "node-2", "status": "running"},
        ]
        tags = {
            TAG_RAY_CLUSTER_NAME: CLUSTER_NAME,
            TAG_RAY_USER_NODE_TYPE: "worker",
            TAG_RAY_NODE_KIND: NODE_KIND_WORKER,
        }

        with _patched_from_env(fake_client):
            result = provider.create_node_with_resources_and_labels({}, tags, 2, {}, {})

        assert result == {"ws-2": {"id": "ws-2", "name": "node-2", "status": "running"}}
        assert fake_client.workspaces.create.await_count == 2

    @pytest.mark.parametrize("count", [-1, 1.5])
    def test_rejects_invalid_counts(self, count):
        provider = _provider()
        with pytest.raises(ValueError, match="non-negative integer"):
            provider.create_node_with_resources_and_labels({}, {}, count, {}, {})

    def test_rejects_missing_or_inconsistent_identity_tags(self):
        provider = _provider()
        with pytest.raises(ValueError, match=TAG_RAY_USER_NODE_TYPE):
            provider.create_node_with_resources_and_labels({}, {}, 1, {}, {})

        tags = {
            TAG_RAY_CLUSTER_NAME: CLUSTER_NAME,
            TAG_RAY_USER_NODE_TYPE: "worker",
            TAG_RAY_NODE_KIND: NODE_KIND_HEAD,
        }
        with pytest.raises(ValueError, match=TAG_RAY_NODE_KIND):
            provider.create_node_with_resources_and_labels({}, tags, 1, {}, {})


class TestNodeLifecycleFor404:
    def test_is_running_is_false_for_a_workspace_that_no_longer_exists(self):
        provider = _provider()
        fake_client = _FakeClient(co={"id": "co-1"}, workspaces=[], get_by_id={})

        with _patched_from_env(fake_client):
            assert provider.is_running("ws-missing") is False

    def test_is_terminated_is_true_for_a_workspace_that_no_longer_exists(self):
        provider = _provider()
        fake_client = _FakeClient(co={"id": "co-1"}, workspaces=[], get_by_id={})

        with _patched_from_env(fake_client):
            assert provider.is_terminated("ws-missing") is True

    def test_non_404_api_errors_are_not_swallowed(self):
        provider = _provider()
        fake_client = _FakeClient(co={"id": "co-1"}, workspaces=[])
        fake_client.workspaces.get = AsyncMock(
            side_effect=ApiError(500, "workspaces/ws-1/", {"detail": "boom"})
        )

        with _patched_from_env(fake_client), pytest.raises(ApiError):
            provider.is_running("ws-1")


def _reuse_tags(node_type: str) -> dict[str, str]:
    return {
        TAG_RAY_USER_NODE_TYPE: node_type,
        TAG_RAY_NODE_KIND: NODE_KIND_HEAD if node_type == "head" else NODE_KIND_WORKER,
        TAG_RAY_LAUNCH_CONFIG: "launch-hash",
    }


def _paused_reusable(provider, node_type, workspace_id, head_address=None):
    workspace = _autoscaling_head_workspace(workspace_id, "paused") if node_type == "head" else _worker_workspace(
        workspace_id, "paused"
    )
    workspace["end_time"] = (datetime.now(timezone.utc) + timedelta(days=2)).isoformat()
    workspace["description"] = _workspace_tags_description(
        _reuse_tags(node_type), provider._reuse_configuration(node_type, head_address)
    )
    return workspace


class TestResumePausedWorkspaces:
    @pytest.mark.parametrize("value", ["true", 1, None])
    def test_requires_boolean_opt_in(self, value):
        with pytest.raises(ValueError, match="resume_paused_workspaces.*boolean"):
            _provider(resume_paused_workspaces=value)

    def test_requires_cross_process_locking(self):
        with patch("src_ray_provider.node_provider.fcntl", None), pytest.raises(RuntimeError, match="POSIX"):
            _provider(resume_paused_workspaces=True)

    @pytest.mark.parametrize("value", [0, -1, True, float("inf")])
    def test_requires_positive_finite_minimum_ttl(self, value):
        with pytest.raises(ValueError, match="resume_min_ttl_seconds"):
            _provider(resume_min_ttl_seconds=value)

    def test_resumes_head_for_ray_up_and_hides_paused_nodes(self):
        provider = _provider(resume_paused_workspaces=True)
        head = _paused_reusable(provider, "head", "head-1")
        fake_client = _FakeClient(co={"id": "co-1"}, workspaces=[head])

        async def resume(workspace_id):
            assert workspace_id == "head-1"
            head["status"] = "running"

        fake_client.workspaces.resume.side_effect = resume
        fake_client.workspaces.get = AsyncMock(side_effect=lambda workspace_id: head.copy())
        with _patched_from_env(fake_client):
            assert provider.non_terminated_nodes({}) == []
            assert provider.is_terminated("head-1")
            result = provider.create_node({}, _reuse_tags("head"), 1)
            assert provider.non_terminated_nodes({TAG_RAY_NODE_KIND: NODE_KIND_HEAD}) == ["head-1"]
        assert result["head-1"]["status"] == "running"
        assert provider.node_tags("head-1")[TAG_RAY_LAUNCH_CONFIG] == "launch-hash"
        fake_client.workspaces.create.assert_not_awaited()

    def test_resumes_matching_worker_then_creates_remainder_with_head_address(self):
        provider = _provider(resume_paused_workspaces=True)
        head = _autoscaling_head_workspace("head-1")
        head["resource_meta"]["local_ip"] = "10.0.0.10"
        worker = _paused_reusable(provider, "worker", "worker-1", "10.0.0.10")
        provider.set_node_tags("worker-1", {TAG_RAY_NODE_STATUS: STATUS_UP_TO_DATE})
        fake_client = _FakeClient(co={"id": "co-1"}, workspaces=[head, worker])

        async def resume(workspace_id):
            worker["status"] = "running"

        fake_client.workspaces.resume.side_effect = resume
        fake_client.workspaces.get = AsyncMock(side_effect=lambda workspace_id: worker.copy())
        fake_client.workspaces.build_create_payload_from_names.side_effect = (
            lambda **kwargs: SimpleNamespace(payload={"name": kwargs["workspace_name"]})
        )
        fake_client.workspaces.create.return_value = {"id": "worker-2", "status": "running"}

        with _patched_from_env(fake_client):
            result = provider.create_node({}, _reuse_tags("worker"), 2)
            assert TAG_RAY_NODE_STATUS not in provider.node_tags("worker-1")

            autoscaler = StandardAutoscaler.__new__(StandardAutoscaler)
            autoscaler.provider = provider
            autoscaler.available_node_types = {"worker": {"worker_setup_commands": ["echo node setup"]}}
            autoscaler.config = {
                "worker_setup_commands": ["echo global setup"],
                "worker_start_ray_commands": ["echo worker start"],
            }
            autoscaler.num_successful_updates = {}
            with patch.object(StandardAutoscaler, "can_update", return_value=True):
                update = autoscaler.should_update("worker-1")
            assert update.setup_commands == ["echo node setup"]
            assert update.ray_start_commands == ["echo worker start"]

        assert set(result) == {"worker-1", "worker-2"}
        parameters = fake_client.workspaces.build_create_payload_from_names.await_args.kwargs["optional_parameters"]
        assert parameters["do_setup"] == "false"
        assert parameters["head_node_address"] == "10.0.0.10"
        fake_client.workspaces.resume.assert_awaited_once_with("worker-1")
        assert fake_client.workspaces.list.await_count == 2

    def test_reads_independently_encoded_workspace_metadata(self):
        provider = _provider(resume_paused_workspaces=True)
        head = _autoscaling_head_workspace("head-1", "paused")
        head["end_time"] = "2099-01-01T00:00:00Z"
        configuration = provider._reuse_configuration("head", None)
        head["description"] = (
            'src-ray-provider-tags:v1:{"ray-launch-config":"launch-hash",'
            f'"src-reuse-configuration":"{configuration}","other":"ignored"}}'
        )
        client = _FakeClient(co={"id": "co-1"}, workspaces=[head])
        with _patched_from_env(client):
            provider.non_terminated_nodes({})
            assert provider.node_tags("head-1")[TAG_RAY_LAUNCH_CONFIG] == "launch-hash"
        assert provider._can_resume_workspace(head, "head", _reuse_tags("head"), configuration)

    def test_reuse_configuration_hash_covers_creation_settings(self):
        provider = _provider(resume_paused_workspaces=True)
        expected_options = {
            "catalog_item_name": DEFAULT_WORKER_CATALOG_ITEM_NAME,
            "cloud_name": DEFAULT_CLOUD_NAME,
            "os_flavour_name": DEFAULT_OS_FLAVOUR_NAME,
            "size_flavour_name": "4 Core - 16 GB",
            "use_private_network": True,
            "network_name_hint": None,
            "optional_parameters": {
                **EXPECTED_OPTIONAL_PARAMETERS,
                "head_node_address": "10.0.0.10",
            },
        }
        expected = hashlib.sha256(
            json.dumps(expected_options, sort_keys=True, separators=(",", ":")).encode()
        ).hexdigest()
        assert provider._reuse_configuration("worker", "10.0.0.10") == expected

        expected_options["optional_parameters"]["do_setup"] = "true"
        previous_configuration = hashlib.sha256(
            json.dumps(expected_options, sort_keys=True, separators=(",", ":")).encode()
        ).hexdigest()
        worker = _paused_reusable(provider, "worker", "worker-1", "10.0.0.10")
        worker["description"] = _workspace_tags_description(_reuse_tags("worker"), previous_configuration)
        assert not provider._can_resume_workspace(worker, "worker", _reuse_tags("worker"), expected)

    @pytest.mark.parametrize("description", [
        "src-ray-provider-tags:v1:{",
        "src-ray-provider-tags:v1:[]",
        "src-ray-provider-tags:v1:null",
    ])
    def test_malformed_metadata_is_logged_and_not_reused(self, description, caplog):
        provider = _provider(resume_paused_workspaces=True)
        head = _paused_reusable(provider, "head", "head-1")
        head["description"] = description
        client = _FakeClient(co={"id": "co-1"}, workspaces=[head])
        with _patched_from_env(client):
            provider.non_terminated_nodes({})
            assert TAG_RAY_LAUNCH_CONFIG not in provider.node_tags("head-1")
        assert not provider._can_resume_workspace(
            head, "head", _reuse_tags("head"), provider._reuse_configuration("head", None)
        )
        assert "Ignoring malformed Ray tags in workspace description" in caplog.text

    @pytest.mark.parametrize("reuse,status,inactive", [
        (False, "paused", True), (False, "pausing", True),
        (True, "paused", True), (True, "pausing", True),
        (False, "running", False), (True, "running", False),
        (False, "creating", False), (True, "resuming", False),
        (False, "deleted", True), (True, "deleted", True),
    ])
    def test_discovery_and_is_terminated_agree(self, reuse, status, inactive):
        provider = _provider(resume_paused_workspaces=reuse)
        worker = _worker_workspace("worker-1", status)
        client = _FakeClient(co={"id": "co-1"}, workspaces=[worker])
        with _patched_from_env(client):
            assert provider.non_terminated_nodes({}) == ([] if inactive else ["worker-1"])
            assert provider.is_terminated("worker-1") is inactive

    @pytest.mark.parametrize("change", ["expired", "missing_end", "naive_end", "bad_end", "wrong_type",
                                       "wrong_cluster", "wrong_launch", "wrong_setup", "wrong_head"])
    def test_rejects_incompatible_workspace(self, change):
        provider = _provider(resume_paused_workspaces=True, resume_min_ttl_seconds=3600)
        worker = _paused_reusable(provider, "worker", "worker-1", "10.0.0.10")
        if change == "expired":
            worker["end_time"] = (datetime.now(timezone.utc) + timedelta(minutes=59)).isoformat()
        elif change == "missing_end":
            del worker["end_time"]
        elif change == "naive_end":
            worker["end_time"] = "2099-01-01T00:00:00"
        elif change == "bad_end":
            worker["end_time"] = "not-a-date"
        elif change == "wrong_type":
            worker["meta"]["flavours"][0]["name"] = "wrong flavour"
        elif change == "wrong_cluster":
            worker["name"] = "ray-other-worker"
        elif change == "wrong_launch":
            worker["description"] = worker["description"].replace("launch-hash", "old-hash")
        elif change == "wrong_setup":
            worker["description"] = _workspace_tags_description(_reuse_tags("worker"))
        elif change == "wrong_head":
            worker["description"] = _workspace_tags_description(
                _reuse_tags("worker"), provider._reuse_configuration("worker", "10.0.0.11")
            )
        assert not provider._can_resume_workspace(
            worker, "worker", _reuse_tags("worker"), provider._reuse_configuration("worker", "10.0.0.10")
        )

    def test_ttl_is_strictly_greater_than_threshold(self):
        now = datetime(2026, 1, 1, tzinfo=timezone.utc)

        class FixedDateTime(datetime):
            @classmethod
            def now(cls, tz=None):
                return now

        provider = _provider(resume_paused_workspaces=True, resume_min_ttl_seconds=3600)
        head = _paused_reusable(provider, "head", "head-1")
        configuration = provider._reuse_configuration("head", None)
        with patch("src_ray_provider.node_provider.datetime", FixedDateTime):
            head["end_time"] = (now + timedelta(seconds=3600)).isoformat()
            assert not provider._can_resume_workspace(head, "head", _reuse_tags("head"), configuration)
            head["end_time"] = (now + timedelta(seconds=3601)).isoformat()
            assert provider._can_resume_workspace(head, "head", _reuse_tags("head"), configuration)

    def test_atomic_claim_failure_propagates_without_creating_a_duplicate(self):
        provider = _provider(resume_paused_workspaces=True)
        head = _paused_reusable(provider, "head", "head-1")
        client = _FakeClient(co={"id": "co-1"}, workspaces=[head])
        client.workspaces.resume.side_effect = ApiError(409, "resume", {"detail": "already claimed"})
        with _patched_from_env(client), pytest.raises(ApiError):
            provider.create_node({}, _reuse_tags("head"), 1)
        client.workspaces.create.assert_not_awaited()

    def test_already_paused_workspace_is_not_paused_again_and_tags_are_discarded(self):
        provider = _provider(resume_paused_workspaces=True)
        client = _FakeClient(
            co={"id": "co-1"}, workspaces=[], get_by_id={"worker-1": _worker_workspace("worker-1", "paused")}
        )
        provider._node_tag_cache.update("worker-1", {"old": "tag"})
        with _patched_from_env(client):
            provider.terminate_node("worker-1")
        client.workspaces.pause.assert_not_awaited()
        client.workspaces.delete.assert_not_awaited()
        assert provider._node_tag_cache.get("worker-1") == {}

    @pytest.mark.parametrize("status", ["paused", "failed"])
    def test_pause_api_error_is_ignored_when_workspace_is_already_inactive(self, status):
        provider = _provider(resume_paused_workspaces=True)
        client = _FakeClient(co={"id": "co-1"}, workspaces=[])
        client.workspaces.get = AsyncMock(side_effect=[
            _worker_workspace("worker-1", "resuming"),
            _worker_workspace("worker-1", status),
        ])
        client.workspaces.pause.side_effect = ApiError(400, "pause", {"detail": "invalid state"})

        with _patched_from_env(client):
            provider.terminate_node("worker-1")

        client.workspaces.pause.assert_awaited_once_with("worker-1")
        if status == "failed":
            client.workspaces.delete.assert_awaited_once_with("worker-1")
        else:
            client.workspaces.delete.assert_not_awaited()

    def test_pause_api_error_is_raised_when_workspace_is_still_active(self):
        provider = _provider(resume_paused_workspaces=True)
        client = _FakeClient(co={"id": "co-1"}, workspaces=[])
        client.workspaces.get = AsyncMock(side_effect=[
            _worker_workspace("worker-1", "running"),
            _worker_workspace("worker-1", "running"),
        ])
        pause_error = ApiError(400, "pause", {"detail": "invalid state"})
        client.workspaces.pause.side_effect = pause_error

        with _patched_from_env(client), pytest.raises(ApiError) as exc_info:
            provider.terminate_node("worker-1")

        assert exc_info.value is pause_error

    def test_waits_until_pause_is_complete(self):
        provider = _provider(resume_paused_workspaces=True)
        client = _FakeClient(co={"id": "co-1"}, workspaces=[])
        client.workspaces.get = AsyncMock(side_effect=[
            _worker_workspace("worker-1", "pausing"),
            _worker_workspace("worker-1", "paused"),
        ])
        with _patched_from_env(client), patch("src_ray_provider.node_provider.asyncio.sleep", new_callable=AsyncMock):
            provider.terminate_node("worker-1")
        assert client.workspaces.get.await_count == 2

    def test_pause_timeout_reports_target_and_retains_cached_tags(self):
        provider = _provider(resume_paused_workspaces=True, workspace_creation_timeout=5)
        client = _FakeClient(co={"id": "co-1"}, workspaces=[])
        client.workspaces.get = AsyncMock(return_value=_worker_workspace("worker-1", "pausing"))
        provider._node_tag_cache.update("worker-1", {"old": "tag"})
        clock = SimpleNamespace(now=0.0)

        async def advance(seconds):
            clock.now += seconds

        with (
            _patched_from_env(client),
            patch("src_ray_provider.node_provider.asyncio.get_running_loop",
                  return_value=SimpleNamespace(time=lambda: clock.now)),
            patch("src_ray_provider.node_provider.asyncio.sleep", side_effect=advance),
            pytest.raises(TimeoutError, match="did not reach 'paused' state for 5 seconds"),
        ):
            provider.terminate_node("worker-1")
        assert client.workspaces.get.await_count == 3
        assert provider._node_tag_cache.get("worker-1") == {"old": "tag"}

    def test_failed_workspace_is_deleted_on_termination_even_when_reuse_enabled(self):
        provider = _provider(resume_paused_workspaces=True)
        client = _FakeClient(co={"id": "co-1"}, workspaces=[])
        client.workspaces.get = AsyncMock(return_value=_worker_workspace("worker-1", "failed"))
        with _patched_from_env(client):
            provider.terminate_node("worker-1")
        client.workspaces.delete.assert_awaited_once_with("worker-1")
        client.workspaces.pause.assert_not_awaited()

    def test_resume_waits_for_pause_tag_cleanup(self):
        pausing_provider = _provider(resume_paused_workspaces=True)
        resuming_provider = _provider(resume_paused_workspaces=True)
        head = _paused_reusable(pausing_provider, "head", "head-1")
        head["status"] = "running"
        client = _FakeClient(co={"id": "co-1"}, workspaces=[head])
        client.workspaces.get = AsyncMock(side_effect=lambda workspace_id: head.copy())
        cleanup_started = threading.Event()
        allow_cleanup = threading.Event()
        resume_called = threading.Event()
        resume_started = threading.Event()
        original_discard = pausing_provider._node_tag_cache.discard

        async def pause(workspace_id):
            head["status"] = "paused"

        async def resume(workspace_id):
            resume_called.set()
            head["status"] = "running"

        def delayed_discard(node_ids):
            cleanup_started.set()
            if not allow_cleanup.wait(timeout=10):
                raise TimeoutError("test did not release cleanup")
            original_discard(node_ids)

        def resume_node():
            resume_started.set()
            return resuming_provider.create_node({}, tags, 1)

        client.workspaces.pause.side_effect = pause
        client.workspaces.resume.side_effect = resume
        tags = {**_reuse_tags("head"), "new-status": "new"}
        with (
            _patched_from_env(client),
            patch.object(pausing_provider._node_tag_cache, "discard", side_effect=delayed_discard),
            ThreadPoolExecutor(max_workers=2) as executor,
        ):
            pausing = executor.submit(pausing_provider.terminate_node, "head-1")
            try:
                assert cleanup_started.wait(timeout=10)
                resuming = executor.submit(resume_node)
                assert resume_started.wait(timeout=10)
                assert not resume_called.wait(timeout=0.2)
            finally:
                allow_cleanup.set()
            pausing.result(timeout=10)
            assert list(resuming.result(timeout=10)) == ["head-1"]
        assert resuming_provider._node_tag_cache.get("head-1")["new-status"] == "new"

    def test_resume_waits_for_running_and_clears_old_mutable_tags(self):
        provider = _provider(resume_paused_workspaces=True)
        head = _paused_reusable(provider, "head", "head-1")
        client = _FakeClient(co={"id": "co-1"}, workspaces=[head])
        client.workspaces.get = AsyncMock(side_effect=[
            {**head, "status": "resuming"},
            {**head, "status": "running"},
        ])
        provider._node_tag_cache.update("head-1", {"old": "tag"})
        with _patched_from_env(client), patch("src_ray_provider.node_provider.asyncio.sleep", new_callable=AsyncMock):
            assert provider.create_node({}, _reuse_tags("head"), 1)["head-1"]["status"] == "running"
        assert "old" not in provider._node_tag_cache.get("head-1")
        assert client.workspaces.get.await_count == 2

    def test_resume_terminal_status_is_reported(self):
        provider = _provider(resume_paused_workspaces=True)
        head = _paused_reusable(provider, "head", "head-1")
        client = _FakeClient(co={"id": "co-1"}, workspaces=[head])
        client.workspaces.get = AsyncMock(return_value={**head, "status": "failed"})
        with _patched_from_env(client), pytest.raises(RuntimeError, match="terminal status 'failed'"):
            provider.create_node({}, _reuse_tags("head"), 1)

    def test_concurrent_local_head_claims_resume_only_once(self):
        provider = _provider(resume_paused_workspaces=True)
        second_provider = _provider(resume_paused_workspaces=True)
        head = _paused_reusable(provider, "head", "head-1")
        client = _FakeClient(co={"id": "co-1"}, workspaces=[head])
        resuming = threading.Event()
        release = threading.Event()

        async def resume(workspace_id):
            resuming.set()
            if not release.wait(timeout=10):
                raise TimeoutError("test did not release resume")
            head["status"] = "running"

        client.workspaces.resume.side_effect = resume
        client.workspaces.get = AsyncMock(side_effect=lambda workspace_id: head.copy())
        with _patched_from_env(client), ThreadPoolExecutor(max_workers=2) as executor:
            first = executor.submit(provider.create_node, {}, _reuse_tags("head"), 1)
            try:
                assert resuming.wait(timeout=10)
                second = executor.submit(second_provider.create_node, {}, _reuse_tags("head"), 1)
            finally:
                release.set()
            assert list(first.result(timeout=10)) == ["head-1"]
            with pytest.raises(RuntimeError, match="another head"):
                second.result(timeout=10)
        client.workspaces.resume.assert_awaited_once_with("head-1")
        client.workspaces.create.assert_not_awaited()

    def test_concurrent_local_head_creation_is_serialized(self):
        provider = _provider(resume_paused_workspaces=True)
        second_provider = _provider(resume_paused_workspaces=True)
        workspaces = []
        client = _FakeClient(co={"id": "co-1"}, workspaces=workspaces)
        submitting = threading.Event()
        release = threading.Event()
        client.workspaces.build_create_payload_from_names.side_effect = (
            lambda **kwargs: SimpleNamespace(payload={"name": kwargs["workspace_name"]})
        )

        async def create(payload):
            submitting.set()
            if not release.wait(timeout=10):
                raise TimeoutError("test did not release creation")
            head = _autoscaling_head_workspace("head-1", name=payload["name"])
            workspaces.append(head)
            return head

        client.workspaces.create.side_effect = create
        with _patched_from_env(client), ThreadPoolExecutor(max_workers=2) as executor:
            first = executor.submit(provider.create_node, {}, _reuse_tags("head"), 1)
            try:
                assert submitting.wait(timeout=10)
                second = executor.submit(second_provider.create_node, {}, _reuse_tags("head"), 1)
            finally:
                release.set()
            assert list(first.result(timeout=10)) == ["head-1"]
            with pytest.raises(RuntimeError, match="another head"):
                second.result(timeout=10)
        client.workspaces.create.assert_awaited_once()
        parameters = client.workspaces.build_create_payload_from_names.await_args.kwargs["optional_parameters"]
        assert parameters["do_setup"] == "false"
        assert "head_node_address" not in parameters

    def test_matches_custom_catalogue_item_and_flavour(self):
        provider = _provider(
            resume_paused_workspaces=True,
            node_types={
                "head": {"size_flavour_name": "2 Core - 8 GB"},
                "worker": {"catalog_item_name": "Custom Worker", "size_flavour_name": "8 Core - 32 GB"},
            },
        )
        worker = _paused_reusable(provider, "worker", "worker-1", "10.0.0.10")
        worker["meta"]["application_name"] = "Custom Worker"
        worker["meta"]["flavours"][0]["name"] = "8 Core - 32 GB"
        assert provider._can_resume_workspace(
            worker, "worker", _reuse_tags("worker"), provider._reuse_configuration("worker", "10.0.0.10")
        )

    def test_worker_creation_requires_a_running_head_with_private_ip(self):
        provider = _provider(resume_paused_workspaces=True)
        client = _FakeClient(co={"id": "co-1"}, workspaces=[_autoscaling_head_workspace("head-1")])
        with _patched_from_env(client), pytest.raises(ValueError, match="no private IP"):
            provider.create_node({}, _reuse_tags("worker"), 1)
        client.workspaces.create.assert_not_awaited()
