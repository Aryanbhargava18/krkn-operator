#!/usr/bin/env python3
"""
krkn-operator-data-provider
gRPC server that provides data from Kubernetes clusters using krkn-lib
"""

import base64
import logging
import os
import subprocess
import tempfile
from concurrent import futures

# Disable gRPC and glog warnings BEFORE importing grpc
os.environ['GRPC_VERBOSITY'] = 'ERROR'
os.environ['GRPC_TRACE'] = ''
os.environ['GRPC_GO_LOG_VERBOSITY_LEVEL'] = '999'
os.environ['GRPC_GO_LOG_SEVERITY_LEVEL'] = 'ERROR'
# Disable glog (used by kubectl client-go)
os.environ['GLOG_logtostderr'] = '0'
os.environ['GLOG_v'] = '0'
os.environ['GLOG_stderrthreshold'] = '3'  # Only FATAL

import grpc
from generated import dataprovider_pb2, dataprovider_pb2_grpc
from krkn_lib.k8s import KrknKubernetes


# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


ALLOWED_COMMANDS = frozenset({"kubectl", "oc"})
ALLOWED_SUBCOMMANDS = frozenset({
    "get",
    "describe",
    "logs",
    "top",
    "explain",
    "version",
    "api-resources",
    "api-versions",
    "cluster-info",
})
ALLOWED_VALUE_FLAGS = frozenset({
    "L",
    "api-group",
    "api-version",
    "c",
    "categories",
    "chunk-size",
    "container",
    "field-selector",
    "l",
    "label-columns",
    "limit-bytes",
    "max-log-requests",
    "n",
    "namespace",
    "o",
    "output",
    "selector",
    "since",
    "since-time",
    "sort-by",
    "subresource",
    "tail",
    "verbs",
})
ALLOWED_BOOLEAN_FLAGS = frozenset({
    "A",
    "all",
    "all-containers",
    "all-namespaces",
    "cached",
    "client",
    "containers",
    "h",
    "help",
    "ignore-errors",
    "ignore-not-found",
    "namespaced",
    "no-headers",
    "p",
    "prefix",
    "previous",
    "recursive",
    "short",
    "show-events",
    "show-kind",
    "show-labels",
    "show-managed-fields",
    "sum",
    "timestamps",
    "use-protocol-buffers",
})


def _is_negative_integer(value):
    return len(value) >= 2 and value.startswith("-") and value[1:].isdigit()


def _is_safe_flag_value(key, value):
    if any(ch in value for ch in ("\x00", "\r", "\n")):
        return False
    trimmed = value.strip()
    if not trimmed:
        return False
    if trimmed.startswith("-"):
        return key == "tail" and _is_negative_integer(trimmed)
    return True


def build_kubectl_command(request, kubeconfig_path):
    """Build a validated argv list for kubectl/oc without shell interpolation."""
    if request.command not in ALLOWED_COMMANDS:
        raise ValueError(f"Command '{request.command}' is not permitted")
    if request.subcommand and request.subcommand not in ALLOWED_SUBCOMMANDS:
        raise ValueError(f"Subcommand '{request.subcommand}' is not permitted")

    cmd = [request.command]
    if request.subcommand:
        cmd.append(request.subcommand)

    for arg in request.args:
        trimmed = arg.strip()
        if not trimmed or trimmed.startswith("-") or any(ch in arg for ch in ("\x00", "\r", "\n")):
            raise ValueError(f"Argument '{arg}' is not permitted")
        cmd.append(arg)

    for key, value in request.flags.items():
        if key in ALLOWED_BOOLEAN_FLAGS and key not in ALLOWED_VALUE_FLAGS:
            if value not in ("true", "false"):
                raise ValueError(f"Boolean flag '{key}' does not accept value '{value}'")
        elif key not in ALLOWED_VALUE_FLAGS or not _is_safe_flag_value(key, value):
            raise ValueError(f"Flag '{key}' or its value is not permitted")
        prefix = "-" if len(key) == 1 else "--"
        # Bind flag and value in one argv element so boolean/short flags never reinterpret values as separate flags.
        cmd.append(f"{prefix}{key}={value}")

    for flag in request.boolean_flags:
        if flag not in ALLOWED_BOOLEAN_FLAGS:
            raise ValueError(f"Boolean flag '{flag}' is not permitted")
        prefix = "-" if len(flag) == 1 else "--"
        cmd.append(f"{prefix}{flag}")

    cmd.append(f"--kubeconfig={kubeconfig_path}")
    return cmd


class DataProviderServicer(dataprovider_pb2_grpc.DataProviderServiceServicer):
    """Implementation of DataProviderService"""

    def GetNodes(self, request, context):
        """
        Get list of nodes from a Kubernetes cluster

        Args:
            request: GetNodesRequest containing kubeconfig in base64
            context: gRPC context

        Returns:
            GetNodesResponse containing list of node names
        """
        try:
            logger.info("Received GetNodes request")

            # Decode base64 kubeconfig
            kubeconfig_decoded = base64.b64decode(request.kubeconfig_base64).decode('utf-8')
            logger.debug("Kubeconfig decoded successfully")

            # Initialize KrknKubernetes with the kubeconfig string
            krkn_k8s = KrknKubernetes(kubeconfig_path="",kubeconfig_string=kubeconfig_decoded)
            logger.info("KrknKubernetes initialized successfully")
            logger.info(f"kubeconfig {kubeconfig_decoded}")

            # Get list of nodes
            nodes = krkn_k8s.list_nodes()
            logger.info(f"Retrieved {len(nodes)} nodes from cluster")

            # Return response
            response = dataprovider_pb2.GetNodesResponse(nodes=nodes)
            return response

        except ValueError as e:
            logger.warning(f"Rejected unsafe ExecuteKubectl request: {str(e)}")
            context.set_code(grpc.StatusCode.INVALID_ARGUMENT)
            context.set_details(str(e))
            return dataprovider_pb2.ExecuteKubectlResponse(
                stdout_base64="",
                stderr_base64="",
                exit_code=-1,
                error="not_permitted"
            )

        except Exception as e:
            logger.error(f"Error in GetNodes: {str(e)}", exc_info=True)
            context.set_code(grpc.StatusCode.INTERNAL)
            context.set_details(f"Failed to get nodes: {str(e)}")
            return dataprovider_pb2.GetNodesResponse()

    def ExecuteKubectl(self, request, context):
        """
        Execute kubectl or oc command with read-only permissions

        Args:
            request: ExecuteKubectlRequest containing command details and kubeconfig
            context: gRPC context

        Returns:
            ExecuteKubectlResponse containing stdout/stderr in base64 and exit code
        """
        try:
            logger.info(f"Received ExecuteKubectl request: {request.command} {request.subcommand}")

            # Decode base64 kubeconfig
            kubeconfig_decoded = base64.b64decode(request.kubeconfig_base64).decode('utf-8')
            logger.debug("Kubeconfig decoded successfully")

            # Create temporary kubeconfig file (auto-deleted when context exits)
            with tempfile.NamedTemporaryFile(mode='w', delete=True, suffix='.kubeconfig') as kubeconfig_file:
                kubeconfig_file.write(kubeconfig_decoded)
                kubeconfig_file.flush()  # Ensure data is written to disk
                logger.debug(f"Temporary kubeconfig created at {kubeconfig_file.name}")

                # Build validated command argv
                cmd = build_kubectl_command(request, kubeconfig_file.name)

                logger.info(f"Executing command: {' '.join(cmd)}")

                # Set timeout (default 120 seconds)
                timeout_seconds = request.timeout_seconds if request.timeout_seconds > 0 else 120

                # Execute command (file exists during execution)
                result = subprocess.run(
                    cmd,
                    capture_output=True,
                    timeout=timeout_seconds
                )

                logger.info(f"Command completed with exit code {result.returncode}")

                # Encode stdout and stderr to base64
                stdout_base64 = base64.b64encode(result.stdout).decode('utf-8')
                stderr_base64 = base64.b64encode(result.stderr).decode('utf-8')

                # Return response
                response = dataprovider_pb2.ExecuteKubectlResponse(
                    stdout_base64=stdout_base64,
                    stderr_base64=stderr_base64,
                    exit_code=result.returncode,
                    error=""
                )
                return response
                # Temporary file is automatically deleted here when exiting 'with' block

        except subprocess.TimeoutExpired:
            logger.error(f"Command execution timed out after {timeout_seconds}s")
            context.set_code(grpc.StatusCode.DEADLINE_EXCEEDED)
            context.set_details("Command execution timed out")
            return dataprovider_pb2.ExecuteKubectlResponse(
                stdout_base64="",
                stderr_base64="",
                exit_code=-1,
                error="timeout"
            )

        except FileNotFoundError:
            logger.error(f"Command not found: {request.command}")
            context.set_code(grpc.StatusCode.NOT_FOUND)
            context.set_details(f"Command '{request.command}' not found")
            return dataprovider_pb2.ExecuteKubectlResponse(
                stdout_base64="",
                stderr_base64="",
                exit_code=-1,
                error="not_found"
            )

        except ValueError as e:
            logger.warning(f"Rejected unsafe ExecuteKubectl request: {str(e)}")
            context.set_code(grpc.StatusCode.INVALID_ARGUMENT)
            context.set_details(str(e))
            return dataprovider_pb2.ExecuteKubectlResponse(
                stdout_base64="",
                stderr_base64="",
                exit_code=-1,
                error="not_permitted"
            )

        except Exception as e:
            logger.error(f"Error in ExecuteKubectl: {str(e)}", exc_info=True)
            context.set_code(grpc.StatusCode.INTERNAL)
            context.set_details(f"Failed to execute command: {str(e)}")
            return dataprovider_pb2.ExecuteKubectlResponse(
                stdout_base64="",
                stderr_base64="",
                exit_code=-1,
                error="execution_error"
            )


def serve(port=50051):
    """
    Start the gRPC server

    Args:
        port: Port to listen on (default: 50051)
    """
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
    dataprovider_pb2_grpc.add_DataProviderServiceServicer_to_server(
        DataProviderServicer(), server
    )

    server_address = f'[::]:{port}'
    server.add_insecure_port(server_address)

    logger.info(f"Starting gRPC server on {server_address}")
    server.start()
    logger.info("gRPC server started successfully")

    try:
        server.wait_for_termination()
    except KeyboardInterrupt:
        logger.info("Shutting down gRPC server...")
        server.stop(0)
        logger.info("gRPC server stopped")


if __name__ == '__main__':
    serve()