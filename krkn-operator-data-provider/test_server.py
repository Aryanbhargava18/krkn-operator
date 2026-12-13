"""Unit tests for krkn-operator-data-provider ExecuteKubectl command validation."""

import importlib.util
import sys
import types
import unittest
from pathlib import Path
from types import SimpleNamespace


def _load_server_module():
    server_path = Path(__file__).resolve().parent / "server.py"
    if "grpc" not in sys.modules:
        grpc_stub = types.ModuleType("grpc")
        grpc_stub.StatusCode = SimpleNamespace(
            DEADLINE_EXCEEDED="DEADLINE_EXCEEDED",
            NOT_FOUND="NOT_FOUND",
            INVALID_ARGUMENT="INVALID_ARGUMENT",
            INTERNAL="INTERNAL",
        )
        sys.modules["grpc"] = grpc_stub

    if "generated" not in sys.modules:
        gen_pkg = types.ModuleType("generated")
        pb2 = types.ModuleType("generated.dataprovider_pb2")
        pb2.ExecuteKubectlResponse = lambda **kwargs: SimpleNamespace(**kwargs)
        pb2.GetNodesResponse = lambda **kwargs: SimpleNamespace(**kwargs)
        pb2_grpc = types.ModuleType("generated.dataprovider_pb2_grpc")
        pb2_grpc.DataProviderServiceServicer = object
        gen_pkg.dataprovider_pb2 = pb2
        gen_pkg.dataprovider_pb2_grpc = pb2_grpc
        sys.modules["generated"] = gen_pkg
        sys.modules["generated.dataprovider_pb2"] = pb2
        sys.modules["generated.dataprovider_pb2_grpc"] = pb2_grpc

    if "krkn_lib.k8s" not in sys.modules:
        krkn_lib_pkg = types.ModuleType("krkn_lib")
        krkn_k8s_pkg = types.ModuleType("krkn_lib.k8s")
        krkn_k8s_pkg.KrknKubernetes = object
        sys.modules["krkn_lib"] = krkn_lib_pkg
        sys.modules["krkn_lib.k8s"] = krkn_k8s_pkg

    spec = importlib.util.spec_from_file_location("dp_server", server_path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


SERVER_MOD = _load_server_module()


class BuildKubectlCommandTests(unittest.TestCase):
    def _req(self, **overrides):
        defaults = {
            "command": "kubectl",
            "subcommand": "get",
            "args": ["pods"],
            "flags": {},
            "boolean_flags": [],
        }
        defaults.update(overrides)
        return SimpleNamespace(**defaults)

    def test_binds_flag_values_as_single_argv_elements(self):
        cmd = SERVER_MOD.build_kubectl_command(
            self._req(
                flags={"n": "default", "output": "yaml"},
                boolean_flags=["A", "show-labels"],
            ),
            "/tmp/test.kubeconfig",
        )
        self.assertEqual(
            cmd,
            [
                "kubectl",
                "get",
                "pods",
                "-n=default",
                "--output=yaml",
                "-A",
                "--show-labels",
                "--kubeconfig=/tmp/test.kubeconfig",
            ],
        )

    def test_allows_negative_tail_count(self):
        cmd = SERVER_MOD.build_kubectl_command(
            self._req(subcommand="logs", args=["nginx"], flags={"tail": "-1"}),
            "/tmp/test.kubeconfig",
        )
        self.assertIn("--tail=-1", cmd)

    def test_allows_empty_subcommand_for_help(self):
        cmd = SERVER_MOD.build_kubectl_command(
            self._req(subcommand="", args=[]),
            "/tmp/test.kubeconfig",
        )
        self.assertEqual(cmd, ["kubectl", "--kubeconfig=/tmp/test.kubeconfig"])

    def test_rejects_impersonation_and_smuggled_flags(self):
        bad_requests = [
            self._req(command="bash"),
            self._req(subcommand="delete"),
            self._req(args=["--as=system:admin"]),
            self._req(flags={"as": "system:admin"}),
            self._req(flags={"as-group": "system:masters"}),
            self._req(flags={"show-labels": "--as=system:admin"}),
            self._req(flags={"namespace": "--as=system:admin"}),
            self._req(flags={"tail": "-s"}),
            self._req(flags={"server": "https://evil.example:6443"}),
            self._req(boolean_flags=["raw"]),
            self._req(boolean_flags=["watch"]),
        ]
        for req in bad_requests:
            with self.assertRaises(ValueError):
                SERVER_MOD.build_kubectl_command(req, "/tmp/test.kubeconfig")


if __name__ == "__main__":
    unittest.main()
