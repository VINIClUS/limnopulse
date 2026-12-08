from typing import Required, TypedDict

LOCAL_ENVIRONMENTS = frozenset({"local", "test"})


class AwsClientKwargs(TypedDict, total=False):
    region_name: Required[str]
    endpoint_url: str
    aws_access_key_id: str
    aws_secret_access_key: str


def aws_client_kwargs(
    *, region_name: str, app_env: str, endpoint_url: str | None
) -> AwsClientKwargs:
    kwargs: AwsClientKwargs = {"region_name": region_name}
    if endpoint_url is not None:
        kwargs["endpoint_url"] = endpoint_url
        if app_env in LOCAL_ENVIRONMENTS:
            kwargs["aws_access_key_id"] = "local"
            kwargs["aws_secret_access_key"] = "local"
    return kwargs
