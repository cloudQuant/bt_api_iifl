from bt_api_iifl.transport import IiflTransportConfig, build_request_context


def test_transport_config_uses_timeout_and_base_url() -> None:
    config = IiflTransportConfig(base_url="https://ttblaze.iifl.com", timeout_sec=12.5)

    assert config.base_url == "https://ttblaze.iifl.com"
    assert config.timeout_sec == 12.5


def test_build_request_context_combines_method_path_headers_and_timeout() -> None:
    context = build_request_context(
        method="POST",
        path="/user/balance",
        headers={"Authorization": "demo-token"},
        timeout_sec=8.0,
    )

    assert context["method"] == "POST"
    assert context["path"] == "/user/balance"
    assert context["headers"]["Authorization"] == "demo-token"
    assert context["timeout_sec"] == 8.0
