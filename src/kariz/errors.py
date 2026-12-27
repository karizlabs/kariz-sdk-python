import grpc


class KarizError(Exception):
    def __init__(self, code: str, message: str):
        super().__init__(message)
        self.code = code


class NonRetryableError(Exception):
    pass


def from_rpc(error: grpc.RpcError) -> KarizError:
    status = error.code()
    names = {grpc.StatusCode.DEADLINE_EXCEEDED: "timeout", grpc.StatusCode.RESOURCE_EXHAUSTED: "resource_exhausted"}
    return KarizError(names.get(status, status.name.lower()), error.details() or status.name)
