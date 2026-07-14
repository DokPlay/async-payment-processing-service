from types import SimpleNamespace
from typing import Any, cast

import pytest

from payment_service.api.main import create_app
from payment_service.core.config import Settings
from payment_service.core.container import ApplicationContainer
from payment_service.worker import create_worker


@pytest.mark.parametrize("service_role", ["consumer", "migration"])
def test_api_factory_rejects_non_api_runtime_role(service_role: str) -> None:
    settings = Settings(
        service_role=service_role,  # type: ignore[arg-type]
        _env_file=None,
    )
    container = cast(
        ApplicationContainer,
        SimpleNamespace(settings=settings),
    )

    with pytest.raises(RuntimeError, match="API runtime requires"):
        create_app(container)


@pytest.mark.parametrize("service_role", ["api", "migration"])
def test_worker_factory_rejects_non_consumer_runtime_role(service_role: str) -> None:
    settings = Settings(
        service_role=service_role,  # type: ignore[arg-type]
        _env_file=None,
    )

    with pytest.raises(RuntimeError, match="consumer runtime requires"):
        create_worker(cast(Any, settings))
