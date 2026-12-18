from __future__ import annotations

import logging
from copy import deepcopy

from kubernetes import client

from hearth.constants import CLUSTER_SLOT_RESOURCE, MAX_CLUSTER_SLOTS
from hearth.settings import settings

logger = logging.getLogger(__name__)

KUEUE_GROUP = "kueue.x-k8s.io"
KUEUE_VERSION = "v1beta2"
KUEUE_RESOURCE_FLAVOR_PLURAL = "resourceflavors"
KUEUE_CLUSTER_QUEUE_PLURAL = "clusterqueues"


class KueueClient:
    def __init__(self, k8s_client: client.CustomObjectsApi) -> None:
        self._k8s = k8s_client

    @staticmethod
    def _gpu_resource_name(gpu_type: str) -> str:
        return f"{settings.gpu_resource_prefix}{gpu_type.lower()}"

    @staticmethod
    def _cluster_resource_group(resource_groups: list[dict]) -> dict:
        for group in resource_groups:
            if CLUSTER_SLOT_RESOURCE in group.get("coveredResources", []):
                return group

        # Older queues can have GPU quota before they have cluster slots.
        for group in resource_groups:
            if any(
                resource.startswith(settings.gpu_resource_prefix)
                for resource in group.get("coveredResources", [])
            ):
                return group
        return resource_groups[0]

    def _patch_resource_groups(self, cluster_queue: dict, resource_groups: list[dict]) -> dict:
        body = {"spec": {"resourceGroups": resource_groups}}
        if resource_version := cluster_queue.get("metadata", {}).get("resourceVersion"):
            body["metadata"] = {"resourceVersion": resource_version}
        return self._k8s.patch_cluster_custom_object(
            group=KUEUE_GROUP,
            version=KUEUE_VERSION,
            plural=KUEUE_CLUSTER_QUEUE_PLURAL,
            name=settings.kueue_cluster_queue_name,
            body=body,
        )

    def list_flavors(self) -> set[str]:
        result = self._k8s.list_cluster_custom_object(
            group=KUEUE_GROUP,
            version=KUEUE_VERSION,
            plural=KUEUE_RESOURCE_FLAVOR_PLURAL,
        )
        return {item["metadata"]["name"] for item in result.get("items", [])}

    def create_flavor(self, flavor_name: str) -> dict | None:
        body = {
            "apiVersion": f"{KUEUE_GROUP}/{KUEUE_VERSION}",
            "kind": "ResourceFlavor",
            "metadata": {"name": flavor_name},
            "spec": {
                "nodeLabels": {"fournos.dev/cluster": flavor_name},
            },
        }
        try:
            result = self._k8s.create_cluster_custom_object(
                group=KUEUE_GROUP,
                version=KUEUE_VERSION,
                plural=KUEUE_RESOURCE_FLAVOR_PLURAL,
                body=body,
            )
            logger.info("Created ResourceFlavor %s", flavor_name)
            return result
        except client.exceptions.ApiException as exc:
            if exc.status == 409:
                logger.debug("ResourceFlavor %s already exists", flavor_name)
                return None
            raise

    def add_flavor_to_cluster_queue(self, flavor_name: str) -> dict | None:
        cq_name = settings.kueue_cluster_queue_name
        try:
            cq = self._k8s.get_cluster_custom_object(
                group=KUEUE_GROUP,
                version=KUEUE_VERSION,
                plural=KUEUE_CLUSTER_QUEUE_PLURAL,
                name=cq_name,
            )
        except client.exceptions.ApiException as exc:
            if exc.status == 404:
                logger.warning("ClusterQueue %s not found", cq_name)
                return None
            raise

        resource_groups = deepcopy(cq.get("spec", {}).get("resourceGroups", []))
        if not resource_groups:
            logger.warning("ClusterQueue %s has no resourceGroups", cq_name)
            return None

        rg = self._cluster_resource_group(resource_groups)
        flavors = rg.get("flavors", [])

        for f in flavors:
            if f["name"] == flavor_name:
                logger.debug("Flavor %s already in ClusterQueue %s", flavor_name, cq_name)
                return None

        covered = list(rg.get("coveredResources", []))
        if CLUSTER_SLOT_RESOURCE not in covered:
            covered.append(CLUSTER_SLOT_RESOURCE)
            for flavor in flavors:
                flavor.setdefault("resources", []).append(
                    {"name": CLUSTER_SLOT_RESOURCE, "nominalQuota": 0}
                )
        rg["coveredResources"] = covered

        resources = [
            {
                "name": resource,
                "nominalQuota": MAX_CLUSTER_SLOTS if resource == CLUSTER_SLOT_RESOURCE else 0,
            }
            for resource in covered
        ]
        flavors.append({"name": flavor_name, "resources": resources})
        rg["flavors"] = flavors

        result = self._patch_resource_groups(cq, resource_groups)
        logger.info("Added flavor %s to ClusterQueue %s", flavor_name, cq_name)
        return result

    def update_flavor_quotas(
        self,
        flavor_name: str,
        gpu_resources: list[tuple[str, int]] | None,
        cluster_slot_quota: int | None = None,
    ) -> dict | None:
        cq_name = settings.kueue_cluster_queue_name
        try:
            cq = self._k8s.get_cluster_custom_object(
                group=KUEUE_GROUP,
                version=KUEUE_VERSION,
                plural=KUEUE_CLUSTER_QUEUE_PLURAL,
                name=cq_name,
            )
        except client.exceptions.ApiException as exc:
            if exc.status == 404:
                logger.warning("ClusterQueue %s not found, cannot update quotas", cq_name)
                return None
            raise

        current_groups = cq.get("spec", {}).get("resourceGroups", [])
        resource_groups = deepcopy(current_groups)
        if not resource_groups:
            logger.warning("ClusterQueue %s has no resourceGroups", cq_name)
            return None

        rg = self._cluster_resource_group(resource_groups)
        covered = rg.get("coveredResources", [])
        flavors = rg.get("flavors", [])

        target_flavor = None
        for f in flavors:
            if f["name"] == flavor_name:
                target_flavor = f
                break

        if target_flavor is None:
            logger.warning(
                "Flavor %s not found in ClusterQueue %s, cannot update quotas",
                flavor_name,
                cq_name,
            )
            return None

        updates = {}
        if gpu_resources is not None:
            updates.update(
                {name: 0 for name in covered if name.startswith(settings.gpu_resource_prefix)}
            )
            updates.update(
                {self._gpu_resource_name(short_name): count for short_name, count in gpu_resources}
            )

        if cluster_slot_quota is None:
            cluster_slot_quota = next(
                (
                    r["nominalQuota"]
                    for r in target_flavor.get("resources", [])
                    if r["name"] == CLUSTER_SLOT_RESOURCE
                ),
                MAX_CLUSTER_SLOTS,
            )
        updates[CLUSTER_SLOT_RESOURCE] = cluster_slot_quota

        # Keep resource lists aligned with coveredResources for Kueue validation.
        rg["coveredResources"] = list(dict.fromkeys([*covered, *updates]))
        for flavor in flavors:
            existing = {r["name"]: r for r in flavor.get("resources", [])}
            if flavor is target_flavor:
                for resource_name, quota in updates.items():
                    resource = existing.setdefault(resource_name, {"name": resource_name})
                    # Kubernetes returns resource quantities as strings.
                    if str(resource.get("nominalQuota")) != str(quota):
                        resource["nominalQuota"] = quota
            flavor["resources"] = [
                existing.get(name, {"name": name, "nominalQuota": 0})
                for name in rg["coveredResources"]
            ]

        if resource_groups == current_groups:
            return cq

        result = self._patch_resource_groups(cq, resource_groups)
        logger.info(
            "Updated ClusterQueue %s flavor %s quotas: %s",
            cq_name,
            flavor_name,
            gpu_resources,
        )
        return result

    def quarantine_flavor(self, flavor_name: str) -> dict | None:
        """Block new admissions by zeroing the flavor's cluster-slot quota."""
        return self.update_flavor_quotas(flavor_name, None, cluster_slot_quota=0)
