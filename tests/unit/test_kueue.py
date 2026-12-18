"""Tests for KueueClient flavor management."""

from __future__ import annotations

from copy import deepcopy
from unittest.mock import MagicMock

import pytest
from kubernetes.client.exceptions import ApiException

from hearth.core.kueue import KueueClient


@pytest.fixture
def pod_accounting_group() -> dict:
    return {
        "coveredResources": ["pods"],
        "flavors": [
            {"name": "pod-accounting", "resources": [{"name": "pods", "nominalQuota": 100}]}
        ],
    }


class TestCreateFlavor:
    def test_creates_with_correct_spec(self) -> None:
        mock_custom = MagicMock()
        kueue = KueueClient(mock_custom)

        kueue.create_flavor("my-cluster")

        mock_custom.create_cluster_custom_object.assert_called_once()
        body = mock_custom.create_cluster_custom_object.call_args[1]["body"]
        assert body["metadata"]["name"] == "my-cluster"
        assert body["spec"]["nodeLabels"] == {"fournos.dev/cluster": "my-cluster"}

    def test_already_exists_returns_none(self) -> None:
        mock_custom = MagicMock()
        mock_custom.create_cluster_custom_object.side_effect = ApiException(status=409)
        kueue = KueueClient(mock_custom)

        result = kueue.create_flavor("my-cluster")

        assert result is None

    def test_api_error_propagates(self) -> None:
        mock_custom = MagicMock()
        mock_custom.create_cluster_custom_object.side_effect = ApiException(status=500)
        kueue = KueueClient(mock_custom)

        with pytest.raises(ApiException):
            kueue.create_flavor("my-cluster")


class TestAddFlavorToClusterQueue:
    def _make_cq(self, existing_flavors: list[dict] | None = None) -> dict:
        return {
            "spec": {
                "resourceGroups": [
                    {
                        "coveredResources": [
                            "fournos/cluster-slot",
                            "fournos/gpu-a100",
                        ],
                        "flavors": existing_flavors
                        or [
                            {
                                "name": "existing-cluster",
                                "resources": [
                                    {"name": "fournos/cluster-slot", "nominalQuota": 100},
                                    {"name": "fournos/gpu-a100", "nominalQuota": 8},
                                ],
                            }
                        ],
                    }
                ]
            }
        }

    def test_adds_new_flavor_entry(self) -> None:
        mock_custom = MagicMock()
        mock_custom.get_cluster_custom_object.return_value = self._make_cq()
        kueue = KueueClient(mock_custom)

        kueue.add_flavor_to_cluster_queue("new-cluster")

        mock_custom.patch_cluster_custom_object.assert_called_once()
        body = mock_custom.patch_cluster_custom_object.call_args[1]["body"]
        flavors = body["spec"]["resourceGroups"][0]["flavors"]
        assert len(flavors) == 2
        new_flavor = flavors[1]
        assert new_flavor["name"] == "new-cluster"
        resources = {r["name"]: r["nominalQuota"] for r in new_flavor["resources"]}
        assert resources["fournos/cluster-slot"] == 100
        assert resources["fournos/gpu-a100"] == 0

    def test_adds_flavor_to_slot_group_after_pod_accounting(self, pod_accounting_group) -> None:
        cq = self._make_cq()
        cq["metadata"] = {"resourceVersion": "42"}
        groups = cq["spec"]["resourceGroups"]
        groups[0]["coveredResources"].reverse()
        groups[0]["flavors"][0]["resources"].reverse()
        groups.insert(0, deepcopy(pod_accounting_group))
        mock_custom = MagicMock()
        mock_custom.get_cluster_custom_object.return_value = cq

        KueueClient(mock_custom).add_flavor_to_cluster_queue("new-cluster")

        body = mock_custom.patch_cluster_custom_object.call_args[1]["body"]
        assert body["metadata"] == {"resourceVersion": "42"}
        pods, clusters = body["spec"]["resourceGroups"]
        assert pods == pod_accounting_group
        assert clusters["coveredResources"] == ["fournos/gpu-a100", "fournos/cluster-slot"]
        assert clusters["flavors"][-1] == {
            "name": "new-cluster",
            "resources": [
                {"name": "fournos/gpu-a100", "nominalQuota": 0},
                {"name": "fournos/cluster-slot", "nominalQuota": 100},
            ],
        }

    def test_flavor_already_in_cq(self) -> None:
        mock_custom = MagicMock()
        mock_custom.get_cluster_custom_object.return_value = self._make_cq()
        kueue = KueueClient(mock_custom)

        result = kueue.add_flavor_to_cluster_queue("existing-cluster")

        assert result is None
        mock_custom.patch_cluster_custom_object.assert_not_called()

    def test_cq_not_found(self) -> None:
        mock_custom = MagicMock()
        mock_custom.get_cluster_custom_object.side_effect = ApiException(status=404)
        kueue = KueueClient(mock_custom)

        result = kueue.add_flavor_to_cluster_queue("new-cluster")

        assert result is None

    def test_adds_cluster_slot_to_existing_gpu_group(self, pod_accounting_group) -> None:
        cq = {
            "spec": {
                "resourceGroups": [
                    deepcopy(pod_accounting_group),
                    {
                        "coveredResources": ["fournos/gpu-a100"],
                        "flavors": [
                            {
                                "name": "existing-cluster",
                                "resources": [{"name": "fournos/gpu-a100", "nominalQuota": 8}],
                            }
                        ],
                    },
                ]
            }
        }
        mock_custom = MagicMock()
        mock_custom.get_cluster_custom_object.return_value = cq
        kueue = KueueClient(mock_custom)

        kueue.add_flavor_to_cluster_queue("new-cluster")

        body = mock_custom.patch_cluster_custom_object.call_args[1]["body"]
        pods, clusters = body["spec"]["resourceGroups"]
        assert pods == pod_accounting_group
        assert clusters["coveredResources"] == ["fournos/gpu-a100", "fournos/cluster-slot"]
        assert clusters["flavors"][0]["resources"] == [
            {"name": "fournos/gpu-a100", "nominalQuota": 8},
            {"name": "fournos/cluster-slot", "nominalQuota": 0},
        ]

    def test_preserves_existing_flavors(self) -> None:
        existing = [
            {
                "name": "cluster-a",
                "resources": [
                    {"name": "fournos/cluster-slot", "nominalQuota": 100},
                    {"name": "fournos/gpu-a100", "nominalQuota": 4},
                ],
            },
            {
                "name": "cluster-b",
                "resources": [
                    {"name": "fournos/cluster-slot", "nominalQuota": 100},
                    {"name": "fournos/gpu-h100", "nominalQuota": 8},
                ],
            },
        ]
        mock_custom = MagicMock()
        mock_custom.get_cluster_custom_object.return_value = self._make_cq(existing)
        kueue = KueueClient(mock_custom)

        kueue.add_flavor_to_cluster_queue("cluster-c")

        body = mock_custom.patch_cluster_custom_object.call_args[1]["body"]
        flavors = body["spec"]["resourceGroups"][0]["flavors"]
        assert len(flavors) == 3
        assert flavors[0]["name"] == "cluster-a"
        assert flavors[1]["name"] == "cluster-b"


class TestUpdateFlavorQuotas:
    def _make_cq_with_flavor(self, flavor_name: str) -> dict:
        return {
            "spec": {
                "resourceGroups": [
                    {
                        "coveredResources": ["fournos/cluster-slot"],
                        "flavors": [
                            {
                                "name": flavor_name,
                                "resources": [
                                    {"name": "fournos/cluster-slot", "nominalQuota": 100},
                                ],
                            }
                        ],
                    }
                ]
            }
        }

    def test_updates_gpu_quotas(self) -> None:
        mock_custom = MagicMock()
        mock_custom.get_cluster_custom_object.return_value = self._make_cq_with_flavor("cluster-1")
        kueue = KueueClient(mock_custom)

        kueue.update_flavor_quotas("cluster-1", [("a100", 8)])

        mock_custom.patch_cluster_custom_object.assert_called_once()
        body = mock_custom.patch_cluster_custom_object.call_args[1]["body"]
        rg = body["spec"]["resourceGroups"][0]
        assert "fournos/gpu-a100" in rg["coveredResources"]

        flavor = rg["flavors"][0]
        resources = {r["name"]: r["nominalQuota"] for r in flavor["resources"]}
        assert resources["fournos/gpu-a100"] == 8
        assert resources["fournos/cluster-slot"] == 100

    def test_flavor_not_found(self) -> None:
        mock_custom = MagicMock()
        mock_custom.get_cluster_custom_object.return_value = self._make_cq_with_flavor("other")
        kueue = KueueClient(mock_custom)

        result = kueue.update_flavor_quotas("missing", [("a100", 8)])

        assert result is None
        mock_custom.patch_cluster_custom_object.assert_not_called()

    def test_cq_not_found(self) -> None:
        mock_custom = MagicMock()
        mock_custom.get_cluster_custom_object.side_effect = ApiException(status=404)
        kueue = KueueClient(mock_custom)

        result = kueue.update_flavor_quotas("cluster-1", [("a100", 8)])

        assert result is None

    def test_backfills_missing_resources_on_other_flavors(self) -> None:
        cq = {
            "spec": {
                "resourceGroups": [
                    {
                        "coveredResources": ["fournos/cluster-slot"],
                        "flavors": [
                            {
                                "name": "cluster-a",
                                "resources": [
                                    {"name": "fournos/cluster-slot", "nominalQuota": 100},
                                ],
                            },
                            {
                                "name": "cluster-b",
                                "resources": [
                                    {"name": "fournos/cluster-slot", "nominalQuota": 100},
                                ],
                            },
                        ],
                    }
                ]
            }
        }
        mock_custom = MagicMock()
        mock_custom.get_cluster_custom_object.return_value = cq
        kueue = KueueClient(mock_custom)

        kueue.update_flavor_quotas("cluster-a", [("l40s", 2)])

        body = mock_custom.patch_cluster_custom_object.call_args[1]["body"]
        rg = body["spec"]["resourceGroups"][0]

        cluster_b = rg["flavors"][1]
        resource_names = {r["name"] for r in cluster_b["resources"]}
        assert "fournos/gpu-l40s" in resource_names

        l40s_entry = next(r for r in cluster_b["resources"] if r["name"] == "fournos/gpu-l40s")
        assert l40s_entry["nominalQuota"] == 0
        group = body["spec"]["resourceGroups"][0]
        for flavor in group["flavors"]:
            assert [r["name"] for r in flavor["resources"]] == group["coveredResources"]


class TestUpdateFlavorQuotasClusterSlotOverride:
    def _make_cq_with_flavor(self, flavor_name: str, slot_quota: int = 100) -> dict:
        return {
            "spec": {
                "resourceGroups": [
                    {
                        "coveredResources": ["fournos/cluster-slot", "fournos/gpu-a100"],
                        "flavors": [
                            {
                                "name": flavor_name,
                                "resources": [
                                    {"name": "fournos/cluster-slot", "nominalQuota": slot_quota},
                                    {"name": "fournos/gpu-a100", "nominalQuota": 8},
                                ],
                            }
                        ],
                    }
                ]
            }
        }

    def test_explicit_slot_quota_overrides_existing(self) -> None:
        mock_custom = MagicMock()
        mock_custom.get_cluster_custom_object.return_value = self._make_cq_with_flavor("cluster-1")
        kueue = KueueClient(mock_custom)

        kueue.update_flavor_quotas("cluster-1", [], cluster_slot_quota=0)

        body = mock_custom.patch_cluster_custom_object.call_args[1]["body"]
        flavor = body["spec"]["resourceGroups"][0]["flavors"][0]
        resources = {r["name"]: r["nominalQuota"] for r in flavor["resources"]}
        assert resources["fournos/cluster-slot"] == 0
        assert resources["fournos/gpu-a100"] == 0

    def test_explicit_slot_quota_restores(self, pod_accounting_group) -> None:
        mock_custom = MagicMock()
        cq = self._make_cq_with_flavor("cluster-1", slot_quota=0)
        cq["spec"]["resourceGroups"].insert(0, deepcopy(pod_accounting_group))
        mock_custom.get_cluster_custom_object.return_value = cq
        kueue = KueueClient(mock_custom)

        kueue.update_flavor_quotas("cluster-1", [("a100", 8)], cluster_slot_quota=100)

        body = mock_custom.patch_cluster_custom_object.call_args[1]["body"]
        pods, clusters = body["spec"]["resourceGroups"]
        assert pods == pod_accounting_group
        flavor = clusters["flavors"][0]
        resources = {r["name"]: r["nominalQuota"] for r in flavor["resources"]}
        assert resources["fournos/cluster-slot"] == 100
        assert resources["fournos/gpu-a100"] == 8

    def test_no_override_preserves_existing_slot(self) -> None:
        mock_custom = MagicMock()
        mock_custom.get_cluster_custom_object.return_value = self._make_cq_with_flavor(
            "cluster-1", slot_quota=100
        )
        kueue = KueueClient(mock_custom)

        kueue.update_flavor_quotas("cluster-1", [("a100", 4)])

        body = mock_custom.patch_cluster_custom_object.call_args[1]["body"]
        flavor = body["spec"]["resourceGroups"][0]["flavors"][0]
        resources = {r["name"]: r["nominalQuota"] for r in flavor["resources"]}
        assert resources["fournos/cluster-slot"] == 100


class TestQuarantineFlavor:
    def test_zeroes_slots_and_preserves_gpu_quota_and_order(self, pod_accounting_group) -> None:
        mock_custom = MagicMock()
        mock_custom.get_cluster_custom_object.return_value = {
            "metadata": {"resourceVersion": "42"},
            "spec": {
                "resourceGroups": [
                    deepcopy(pod_accounting_group),
                    {
                        "coveredResources": ["fournos/gpu-a100", "fournos/cluster-slot"],
                        "flavors": [
                            {
                                "name": "cluster-1",
                                "resources": [
                                    {"name": "fournos/gpu-a100", "nominalQuota": 8},
                                    {"name": "fournos/cluster-slot", "nominalQuota": 100},
                                ],
                            }
                        ],
                    },
                ]
            },
        }
        kueue = KueueClient(mock_custom)

        kueue.quarantine_flavor("cluster-1")

        body = mock_custom.patch_cluster_custom_object.call_args[1]["body"]
        assert body["metadata"] == {"resourceVersion": "42"}
        pods, group = body["spec"]["resourceGroups"]
        assert pods == pod_accounting_group
        assert group["coveredResources"] == ["fournos/gpu-a100", "fournos/cluster-slot"]
        assert group["flavors"][0]["resources"] == [
            {"name": "fournos/gpu-a100", "nominalQuota": 8},
            {"name": "fournos/cluster-slot", "nominalQuota": 0},
        ]

        for resource in group["flavors"][0]["resources"]:
            resource["nominalQuota"] = str(resource["nominalQuota"])
        mock_custom.get_cluster_custom_object.return_value = body
        mock_custom.patch_cluster_custom_object.reset_mock()
        kueue.quarantine_flavor("cluster-1")

        mock_custom.patch_cluster_custom_object.assert_not_called()


class TestListFlavors:
    def test_returns_flavor_names(self) -> None:
        mock_custom = MagicMock()
        mock_custom.list_cluster_custom_object.return_value = {
            "items": [
                {"metadata": {"name": "cluster-a"}},
                {"metadata": {"name": "cluster-b"}},
            ]
        }
        kueue = KueueClient(mock_custom)

        result = kueue.list_flavors()

        assert result == {"cluster-a", "cluster-b"}

    def test_empty(self) -> None:
        mock_custom = MagicMock()
        mock_custom.list_cluster_custom_object.return_value = {"items": []}
        kueue = KueueClient(mock_custom)

        assert kueue.list_flavors() == set()
