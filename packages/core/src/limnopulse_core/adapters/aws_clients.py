LOCAL_ENVIRONMENTS = frozenset({"local", "test"})


def aws_client_kwargs(
    *, region_name: str, app_env: str, endpoint_url: str | None
) -> dict[str, str]:
    kwargs = {"region_name": region_name}
    if endpoint_url is not None:
        kwargs["endpoint_url"] = endpoint_url
        if app_env in LOCAL_ENVIRONMENTS:
            kwargs["aws_access_key_id"] = "local"
            kwargs["aws_secret_access_key"] = "local"
    return kwargs
