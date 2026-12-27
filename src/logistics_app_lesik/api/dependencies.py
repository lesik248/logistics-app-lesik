from fastapi import Request
from logistics_app_lesik.facades.session_forecast import SessionFacade


def get_session_facade(request: Request) -> SessionFacade:
    return request.app.state.session_facade