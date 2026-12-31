import argparse
import logging
import os
import sys

from gpustack.k8s.bootstrap import RELEASE_NAME
from gpustack.k8s.upgrade_helper import (
    DEFAULT_POLL_INTERVAL_SECONDS,
    UpgradeHelperRunner,
    detect_incluster_namespace,
)
from gpustack.logging import setup_logging

logger = logging.getLogger(__name__)


def setup_upgrade_helper_cmd(subparsers: argparse._SubParsersAction) -> None:
    parser: argparse.ArgumentParser = subparsers.add_parser(
        "upgrade-helper",
        help="Run the in-cluster Kubernetes upgrade helper.",
        description=(
            "One-shot in-cluster helper for Kubernetes cluster upgrades. "
            "Manages prepull DaemonSets and per-node OnDelete Pod replacement."
        ),
    )
    parser.add_argument(
        "--server-url",
        default=os.getenv("GPUSTACK_SERVER_URL"),
        help="GPUStack server URL (default: GPUSTACK_SERVER_URL).",
    )
    parser.add_argument(
        "--cluster-id",
        type=int,
        default=(
            int(os.getenv("GPUSTACK_CLUSTER_ID"))
            if os.getenv("GPUSTACK_CLUSTER_ID")
            else None
        ),
        help="Cluster ID (default: GPUSTACK_CLUSTER_ID).",
    )
    parser.add_argument(
        "--run-id",
        type=int,
        default=(
            int(os.getenv("GPUSTACK_UPGRADE_RUN_ID"))
            if os.getenv("GPUSTACK_UPGRADE_RUN_ID")
            else None
        ),
        help="Upgrade run ID (default: GPUSTACK_UPGRADE_RUN_ID).",
    )
    parser.add_argument(
        "--token",
        default=os.getenv("GPUSTACK_TOKEN"),
        help="Cluster registration token (default: GPUSTACK_TOKEN).",
    )
    parser.add_argument(
        "--namespace",
        default=None,
        help="Kubernetes namespace (default: in-cluster ServiceAccount namespace).",
    )
    parser.add_argument(
        "--release-name",
        default=os.getenv("GPUSTACK_RELEASE_NAME", RELEASE_NAME),
        help="Helm release name prefix (default: gpustack).",
    )
    parser.add_argument(
        "--poll-interval",
        type=float,
        default=DEFAULT_POLL_INTERVAL_SECONDS,
        help="Plan polling interval in seconds (default: 10).",
    )
    parser.set_defaults(func=run)


def run(args: argparse.Namespace) -> None:
    setup_logging()
    missing = [
        name
        for name, value in (
            ("GPUSTACK_SERVER_URL", args.server_url),
            ("GPUSTACK_CLUSTER_ID", args.cluster_id),
            ("GPUSTACK_UPGRADE_RUN_ID", args.run_id),
            ("GPUSTACK_TOKEN", args.token),
        )
        if not value
    ]
    if missing:
        logger.error(
            "Missing required upgrade-helper configuration: %s", ", ".join(missing)
        )
        sys.exit(1)

    namespace = args.namespace or detect_incluster_namespace()
    runner = UpgradeHelperRunner(
        server_url=args.server_url,
        cluster_id=args.cluster_id,
        run_id=args.run_id,
        token=args.token,
        namespace=namespace,
        release_name=args.release_name,
        poll_interval=args.poll_interval,
    )
    runner.run()
