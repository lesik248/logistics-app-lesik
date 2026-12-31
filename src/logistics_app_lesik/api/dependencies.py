from fastapi import Request
from logistics_app_lesik.facades.session_forecast import SessionFacade
from logistics_app_lesik.facades.jobs_facade import JobsFacade


def get_session_facade(request: Request) -> SessionFacade:
    return request.app.state.session_facade

def get_jobs_service(request: Request) -> JobsFacade:
    return request.app.state.jobs_facade