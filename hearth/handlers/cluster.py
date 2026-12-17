from __future__ import annotations

import logging
import re
from datetime import UTC, datetime, timedelta

from kubernetes import client
from urllib3.exceptions import HTTPError

from hearth.constants import (
    COND_GPU_DISCOVERED,
    COND_KUBECONFIG_VALID,
    CRD_GROUP,
    CRD_VERSION,
    FOURNOSJOB_PLURAL,
    LABEL_CLUSTER_LOCK,
    MAX_CLUSTER_SLOTS,
)
from hearth.core.gpu_discovery import GPUDiscoveryError
from hearth.settings import settings
from hearth.state import ctx

logger = logging.getLogger(__name__)

_DURATION_RE = re.compile(r"^(\d+)(m|h|d)$")
_DURATION_UNITS = {"m": "minutes", "h": "hours", "d": "days"}


def parse_duration(s: str) -> timedelta:
    match = _DURATION_RE.match(s)
    if not match:
        raise ValueError(f"Invalid duration: {s!r}")
    value, unit = int(match.group(1)), match.group(2)
    return timedelta(**{_DURATION_UNITS[unit]: value})


def _make_condition(
    cond_type: str,
    status: str,
    reason: str,
    message: str = "",
) -> dict:
    return {
        "type": cond_type,
        "status": status,
        "reason": reason,
        "message": message,
        "lastTransitionTime": datetime.now(UTC).isoformat(),
    }


def _build_gpu_summary(gpus: list[dict]) -> str:
    if not gpus:
        return ""
    parts = [f"{g['count']}x {g['shortName'].upper()}" for g in gpus]
    return ", ".join(parts)


def _check_kubeconfig(spec: dict) -> str:
    secret_name = spec["kubeconfigSecret"]
    core = client.CoreV1Api()
    try:
        core.read_namespaced_secret(secret_name, settings.secrets_namespace)
        return "Valid"
    except (client.exceptions.ApiException, HTTPError) as exc:
        if getattr(exc, "status", None) == 404:
            return "Missing"
        logger.warning("Error checking kubeconfig secret %s: %s", secret_name, exc)
        return "Invalid"


def _lock_job_name(cluster_name: str) -> str:
    return f"hearth-lock-{cluster_name}"


# ---------------------------------------------------------------------------
# CREATE / RESUME
# ---------------------------------------------------------------------------


def on_cluster_create(spec, name, namespace, status, patch, body, **kwargs):
    logger.info("FournosCluster %s: initializing", name)

    kubeconfig_status = _check_kubeconfig(spec)

    if status.get("kubeconfigStatus") != "Unreachable":
        patch.status["kubeconfigStatus"] = kubeconfig_status
    patch.status["locked"] = False
    patch.status["conditions"] = [
        _make_condition(
            COND_KUBECONFIG_VALID,
            "True" if kubeconfig_status == "Valid" else "False",
            kubeconfig_status,
        ),
        _make_condition(COND_GPU_DISCOVERED, "False", "Pending"),
    ]

    ctx.kueue.create_flavor(name)
    ctx.kueue.add_flavor_to_cluster_queue(name)

    owner = spec.get("owner")
    if owner:
        _apply_lock(spec, name, patch, owner)

    logger.info("FournosCluster %s: initialized (kubeconfig=%s)", name, kubeconfig_status)


# ---------------------------------------------------------------------------
# FIELD WATCHES
# ---------------------------------------------------------------------------


def on_owner_change(spec, name, namespace, status, patch, body, old, new, **kwargs):
    if new:
        _apply_lock(spec, name, patch, new)
    else:
        _release_lock(name, patch)


def on_hardware_change(spec, name, old, new, patch, **kwargs):
    if not new:
        return

    gpus = new.get("gpus", [])
    gpu_resources = [(g["shortName"], g["count"]) for g in gpus]

    if gpu_resources:
        try:
            ctx.kueue.update_flavor_quotas(name, gpu_resources)
            logger.info("FournosCluster %s: updated CQ quotas from spec.hardware", name)
        except (client.exceptions.ApiException, HTTPError) as exc:
            logger.warning("FournosCluster %s: failed to update flavor quotas: %s", name, exc)

    patch.status["gpuSummary"] = _build_gpu_summary(gpus)


# ---------------------------------------------------------------------------
# LOCKING
# ---------------------------------------------------------------------------


def _apply_lock(spec: dict, name: str, patch, owner: str) -> None:
    lock_job = _lock_job_name(name)
    _create_sentinel_job(name, lock_job, owner)

    now = datetime.now(UTC)
    patch.status["locked"] = True
    patch.status["ownerSetAt"] = now.isoformat()
    patch.status["lockJobName"] = lock_job

    ttl_str = spec.get("ttl")
    if ttl_str:
        try:
            ttl = parse_duration(ttl_str)
            patch.status["lockExpiresAt"] = (now + ttl).isoformat()
        except ValueError:
            logger.warning("FournosCluster %s: invalid TTL %r, no expiry set", name, ttl_str)
            patch.status["lockExpiresAt"] = None
    else:
        patch.status["lockExpiresAt"] = None

    logger.info(
        "FournosCluster %s: locked by %s (sentinel=%s, ttl=%s)",
        name,
        owner,
        lock_job,
        ttl_str or "indefinite",
    )


def _release_lock(name: str, patch) -> None:
    lock_job = _lock_job_name(name)
    _delete_sentinel_job(lock_job)

    patch.status["locked"] = False
    patch.status["lockExpiresAt"] = None
    patch.status["ownerSetAt"] = None
    patch.status["lockJobName"] = None

    logger.info("FournosCluster %s: unlocked (deleted sentinel %s)", name, lock_job)


def _create_sentinel_job(cluster_name: str, job_name: str, owner: str) -> None:
    body = {
        "apiVersion": f"{CRD_GROUP}/{CRD_VERSION}",
        "kind": "FournosJob",
        "metadata": {
            "name": job_name,
            "namespace": settings.execution_namespace,
            "labels": {
                LABEL_CLUSTER_LOCK: cluster_name,
            },
        },
        "spec": {
            "cluster": cluster_name,
            "exclusive": True,
            "lockOnly": True,
            "owner": owner,
            "displayName": f"Cluster lock: {cluster_name} (owner: {owner})",
            "executionEngine": {"none": {}},
        },
    }
    custom = client.CustomObjectsApi()
    try:
        custom.create_namespaced_custom_object(
            group=CRD_GROUP,
            version=CRD_VERSION,
            namespace=settings.execution_namespace,
            plural=FOURNOSJOB_PLURAL,
            body=body,
        )
        logger.info("Created sentinel FournosJob %s for cluster %s", job_name, cluster_name)
    except client.exceptions.ApiException as exc:
        if exc.status == 409:
            logger.debug("Sentinel FournosJob %s already exists", job_name)
        else:
            raise


def _delete_sentinel_job(job_name: str) -> None:
    custom = client.CustomObjectsApi()
    try:
        custom.delete_namespaced_custom_object(
            group=CRD_GROUP,
            version=CRD_VERSION,
            namespace=settings.execution_namespace,
            plural=FOURNOSJOB_PLURAL,
            name=job_name,
        )
        logger.info("Deleted sentinel FournosJob %s", job_name)
    except client.exceptions.ApiException as exc:
        if exc.status == 404:
            logger.debug("Sentinel FournosJob %s already deleted", job_name)
        else:
            raise


# ---------------------------------------------------------------------------
# TIMER — Reachability, GPU discovery, TTL expiry, self-healing
# ---------------------------------------------------------------------------


def reconcile(spec, name, namespace, status, patch, body, **kwargs):
    kubeconfig_status = _reconcile_kubeconfig(spec, name, status, patch)
    _reconcile_ttl_expiry(spec, name, status, patch)
    if kubeconfig_status == "Valid" and _reconcile_reachability(spec, name, status, patch):
        _reconcile_gpu_discovery(spec, name, status, patch)
    if patch.status.get("kubeconfigStatus", status.get("kubeconfigStatus")) == "Unreachable":
        try:
            ctx.kueue.quarantine_flavor(name)
        except (client.exceptions.ApiException, HTTPError) as exc:
            logger.warning("FournosCluster %s: failed to quarantine flavor: %s", name, exc)
    _reconcile_lock_job(spec, name, status, patch)


def _reconcile_kubeconfig(spec, name, status, patch) -> str:
    current = _check_kubeconfig(spec)
    prev = status.get("kubeconfigStatus")
    # The secret can still exist during an outage. Only a successful probe
    # and quota restoration can clear Unreachable.
    if current != prev and prev != "Unreachable":
        patch.status["kubeconfigStatus"] = current
        patch.status.setdefault("conditions", []).append(
            _make_condition(
                COND_KUBECONFIG_VALID,
                "True" if current == "Valid" else "False",
                current,
            )
        )
        logger.info("FournosCluster %s: kubeconfigStatus changed %s -> %s", name, prev, current)
    return current


def _reconcile_ttl_expiry(spec, name, status, patch):
    if not status.get("locked"):
        return

    expires_at_str = status.get("lockExpiresAt")
    if not expires_at_str:
        return

    try:
        expires_at = datetime.fromisoformat(expires_at_str)
    except (ValueError, TypeError):
        return

    if expires_at.tzinfo is None:
        expires_at = expires_at.replace(tzinfo=UTC)

    if datetime.now(UTC) >= expires_at:
        prev_owner = spec.get("owner", "unknown")
        logger.info("FournosCluster %s: ownership expired (was owned by %s)", name, prev_owner)
        patch.spec["owner"] = ""
        _release_lock(name, patch)


def _backoff_multiplier(failures: int) -> int:
    """Use the base interval, then 2x, 4x, and at most 6x after repeated failures."""
    return min(2 ** max(0, min(failures - 2, 3)), 6)


def _interval_elapsed(timestamp: str | None, interval: timedelta, now: datetime) -> bool:
    if not timestamp:
        return True
    try:
        previous = datetime.fromisoformat(timestamp)
    except (ValueError, TypeError):
        return True
    if previous.tzinfo is None:
        previous = previous.replace(tzinfo=UTC)
    return now - previous >= interval


def _reconcile_reachability(spec, name, status, patch) -> bool:
    """Probe the cluster when due and return whether GPU discovery can proceed."""
    now = datetime.now(UTC)
    failures = status.get("consecutiveProbeFailures", 0)
    interval = timedelta(seconds=settings.reconcile_interval_sec * _backoff_multiplier(failures))
    if not _interval_elapsed(status.get("lastProbeAttempt"), interval, now):
        return failures == 0 and status.get("kubeconfigStatus") != "Unreachable"

    # Measure backoff from this attempt even when the target does not respond.
    patch.status["lastProbeAttempt"] = now.isoformat()
    try:
        ctx.gpu_discovery.probe_cluster(name, spec["kubeconfigSecret"], settings.secrets_namespace)
    except GPUDiscoveryError as exc:
        patch.status["lastProbeFailure"] = datetime.now(UTC).isoformat()
        failures += 1
        patch.status["consecutiveProbeFailures"] = failures
        if failures >= 5:
            patch.status["kubeconfigStatus"] = "Unreachable"
        logger.warning(
            "FournosCluster %s: reachability probe failed (%d consecutive): %s", name, failures, exc
        )
        return False

    patch.status["lastProbeSuccess"] = datetime.now(UTC).isoformat()
    patch.status["consecutiveProbeFailures"] = 0
    return True


def _reconcile_gpu_discovery(spec, name, status, patch):
    effective_status = patch.status.get("kubeconfigStatus", status.get("kubeconfigStatus"))
    if effective_status not in ("Valid", "Unreachable"):
        return

    hardware = spec.get("hardware") or {}
    was_unreachable = effective_status == "Unreachable"

    interval_str = spec.get("gpuDiscoveryInterval", "5m")
    try:
        interval = parse_duration(interval_str)
    except ValueError:
        interval = timedelta(seconds=settings.gpu_discovery_default_interval_sec)

    consecutive_failures = hardware.get("consecutiveFailures", 0)
    interval *= _backoff_multiplier(consecutive_failures)
    if not was_unreachable and not _interval_elapsed(
        hardware.get("lastDiscovery"), interval, datetime.now(UTC)
    ):
        return

    try:
        result = ctx.gpu_discovery.discover_gpus(
            name, spec["kubeconfigSecret"], settings.secrets_namespace
        )
    except GPUDiscoveryError as exc:
        failures = consecutive_failures + 1
        patch.spec.setdefault("hardware", {})["consecutiveFailures"] = failures
        patch.spec["hardware"]["lastError"] = str(exc)

        patch.status.setdefault("conditions", []).append(
            _make_condition(
                COND_GPU_DISCOVERED,
                "False",
                "DiscoveryFailed",
                str(exc),
            )
        )
        logger.warning(
            "FournosCluster %s: GPU discovery failed (%d consecutive): %s",
            name,
            failures,
            exc,
        )
        return

    gpu_dicts = [
        {
            "vendor": g.vendor,
            "model": g.model,
            "shortName": g.short_name,
            "count": g.count,
            "nodeCount": g.node_count,
        }
        for g in result.gpus
    ]

    if was_unreachable:
        # Refresh GPU inventory after a successful probe before reopening admission.
        try:
            restored = ctx.kueue.update_flavor_quotas(
                name,
                [(g["shortName"], g["count"]) for g in gpu_dicts],
                cluster_slot_quota=MAX_CLUSTER_SLOTS,
            )
        except (client.exceptions.ApiException, HTTPError) as exc:
            logger.warning("FournosCluster %s: failed to restore flavor quota: %s", name, exc)
            return
        if restored is None:
            return
        patch.status["kubeconfigStatus"] = "Valid"
        logger.info("FournosCluster %s: recovered, restored ResourceFlavor quota", name)

    patch.spec["hardware"] = {
        "gpus": gpu_dicts,
        "totalGPUs": result.total_gpus,
        "lastDiscovery": result.timestamp,
        "consecutiveFailures": 0,
        "lastError": None,
    }
    patch.status.setdefault("conditions", []).append(
        _make_condition(COND_GPU_DISCOVERED, "True", "Discovered")
    )


def _reconcile_lock_job(spec, name, status, patch):
    if not status.get("locked"):
        return

    lock_job = _lock_job_name(name)
    custom = client.CustomObjectsApi()
    try:
        custom.get_namespaced_custom_object(
            group=CRD_GROUP,
            version=CRD_VERSION,
            namespace=settings.execution_namespace,
            plural=FOURNOSJOB_PLURAL,
            name=lock_job,
        )
    except client.exceptions.ApiException as exc:
        if exc.status == 404:
            owner = spec.get("owner")
            if owner:
                logger.warning(
                    "FournosCluster %s: sentinel job %s missing, recreating", name, lock_job
                )
                _create_sentinel_job(name, lock_job, owner)
            else:
                logger.warning(
                    "FournosCluster %s: sentinel job %s missing and no owner, clearing lock",
                    name,
                    lock_job,
                )
                _release_lock(name, patch)
        else:
            logger.warning("FournosCluster %s: failed to check sentinel job: %s", name, exc)
