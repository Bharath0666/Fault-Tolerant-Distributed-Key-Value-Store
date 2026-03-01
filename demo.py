"""
demo.py — One-script launcher that demonstrates the entire system.

1. Starts 3 StorageNodes + 1 Coordinator as subprocesses.
2. Waits for the cluster to initialize.
3. Runs a series of PUT / GET / DELETE operations.
4. Simulates a node failure and proves reads still succeed.
5. Brings the node back and re-verifies.
"""

import os
import subprocess
import sys
import time
import signal

# Add project root to path
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from config import NODES, COORDINATOR_HOST, COORDINATOR_PORT
from client import KVClient

PYTHON = sys.executable
PROJECT_DIR = os.path.dirname(os.path.abspath(__file__))

# Colors for terminal output
class Color:
    HEADER  = "\033[95m"
    BLUE    = "\033[94m"
    CYAN    = "\033[96m"
    GREEN   = "\033[92m"
    YELLOW  = "\033[93m"
    RED     = "\033[91m"
    BOLD    = "\033[1m"
    END     = "\033[0m"


def banner(text: str) -> None:
    print(f"\n{Color.BOLD}{Color.HEADER}{'═' * 60}")
    print(f"  {text}")
    print(f"{'═' * 60}{Color.END}\n")


def step(text: str) -> None:
    print(f"{Color.CYAN}▸ {text}{Color.END}")


def success(text: str) -> None:
    print(f"  {Color.GREEN}✓ {text}{Color.END}")


def fail(text: str) -> None:
    print(f"  {Color.RED}✗ {text}{Color.END}")


def warn(text: str) -> None:
    print(f"  {Color.YELLOW}⚠ {text}{Color.END}")


def print_response(resp: dict | None) -> None:
    if resp is None:
        fail("No response")
        return
    if resp.get("success"):
        value = resp.get("value")
        if value is not None:
            success(f"Value = {value}  (served_by={resp.get('served_by', '?')})")
        else:
            acks = resp.get("acks", "?")
            success(f"OK (acks={acks})")
    else:
        fail(f"Failed: {resp.get('reason', 'unknown')}")


def main():
    processes = []

    try:
        banner("Starting Fault-Tolerant Distributed Key-Value Store")

        # ── 1. Start storage nodes ────────────────────────
        step("Launching 3 storage nodes…")
        for node_id, (host, port) in NODES.items():
            p = subprocess.Popen(
                [PYTHON, os.path.join(PROJECT_DIR, "storage_node.py"),
                 "--node-id", node_id, "--host", host, "--port", str(port)],
                cwd=PROJECT_DIR,
                stdout=subprocess.PIPE, stderr=subprocess.PIPE,
            )
            processes.append((node_id, p))
            success(f"{node_id} → pid {p.pid} on {host}:{port}")

        time.sleep(1)

        # ── 2. Start coordinator ──────────────────────────
        step("Launching coordinator…")
        coord_proc = subprocess.Popen(
            [PYTHON, os.path.join(PROJECT_DIR, "coordinator.py"),
             "--host", COORDINATOR_HOST, "--port", str(COORDINATOR_PORT)],
            cwd=PROJECT_DIR,
            stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        )
        processes.append(("coordinator", coord_proc))
        success(f"Coordinator → pid {coord_proc.pid} on {COORDINATOR_HOST}:{COORDINATOR_PORT}")

        time.sleep(3)  # let health checks run

        client = KVClient(COORDINATOR_HOST, COORDINATOR_PORT)

        # ── 3. PUT operations ─────────────────────────────
        banner("Writing Keys")
        test_data = {
            "user:1":    "Alice",
            "user:2":    "Bob",
            "user:3":    "Charlie",
            "config:ttl": "3600",
            "session:abc": "active",
        }

        for key, value in test_data.items():
            step(f"PUT {key} = {value}")
            resp = client.put(key, value)
            print_response(resp)

        # ── 4. GET operations ─────────────────────────────
        banner("Reading Keys")
        for key in test_data:
            step(f"GET {key}")
            resp = client.get(key)
            print_response(resp)

        # ── 5. DELETE one key ─────────────────────────────
        banner("Deleting a Key")
        step("DELETE session:abc")
        resp = client.delete("session:abc")
        print_response(resp)

        step("GET session:abc (should be not_found)")
        resp = client.get("session:abc")
        print_response(resp)

        # ── 6. Cluster status ─────────────────────────────
        banner("Cluster Status (all nodes alive)")
        resp = client.status()
        if resp and resp.get("success"):
            for node, alive in resp.get("cluster_status", {}).items():
                icon = "🟢" if alive else "🔴"
                print(f"    {icon} {node}: {'alive' if alive else 'dead'}")

        # ── 7. Simulate node failure ──────────────────────
        banner("Simulating Node Failure")
        kill_id, kill_proc = processes[0]  # kill node1
        step(f"Killing {kill_id} (pid {kill_proc.pid})…")
        kill_proc.terminate()
        kill_proc.wait()
        warn(f"{kill_id} terminated!")

        time.sleep(4)  # let health checker detect the failure

        step("Cluster status after failure:")
        resp = client.status()
        if resp and resp.get("success"):
            for node, alive in resp.get("cluster_status", {}).items():
                icon = "🟢" if alive else "🔴"
                print(f"    {icon} {node}: {'alive' if alive else 'dead'}")

        # ── 8. Read with one node down ────────────────────
        banner("Reading Keys With One Node Down (Fault Tolerance)")
        for key in ["user:1", "user:2", "user:3", "config:ttl"]:
            step(f"GET {key}")
            resp = client.get(key)
            print_response(resp)

        # ── 9. Bring node back ────────────────────────────
        banner("Bringing Node Back")
        node_id_back = kill_id
        host, port = NODES[node_id_back]
        step(f"Restarting {node_id_back}…")
        p = subprocess.Popen(
            [PYTHON, os.path.join(PROJECT_DIR, "storage_node.py"),
             "--node-id", node_id_back, "--host", host, "--port", str(port)],
            cwd=PROJECT_DIR,
            stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        )
        processes[0] = (node_id_back, p)
        success(f"{node_id_back} restarted → pid {p.pid}")

        time.sleep(4)

        step("Cluster status after recovery:")
        resp = client.status()
        if resp and resp.get("success"):
            for node, alive in resp.get("cluster_status", {}).items():
                icon = "🟢" if alive else "🔴"
                print(f"    {icon} {node}: {'alive' if alive else 'dead'}")

        # ── 10. Final reads ───────────────────────────────
        banner("Final Verification — All Nodes Alive")
        for key in ["user:1", "user:2", "user:3", "config:ttl"]:
            step(f"GET {key}")
            resp = client.get(key)
            print_response(resp)

        banner("Demo Complete ✓")
        print(f"{Color.GREEN}The system demonstrated:")
        print(f"  • Consistent hashing for key distribution")
        print(f"  • 3-node replication with quorum writes (W=2)")
        print(f"  • Fault-tolerant reads from replicas (R=1)")
        print(f"  • Node failure detection via heartbeats")
        print(f"  • Node recovery and re-joining{Color.END}\n")

    except KeyboardInterrupt:
        print("\n\nInterrupted.")
    finally:
        # Clean up all subprocesses
        step("Cleaning up subprocesses…")
        for name, p in processes:
            try:
                p.terminate()
                p.wait(timeout=3)
            except Exception:
                p.kill()
        success("All processes terminated.")


if __name__ == "__main__":
    main()
