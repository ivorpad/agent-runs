"""Errors every context raises and the API maps to status codes."""


class DomainError(Exception):
    """Base for errors with a defined meaning to callers."""


class NotFound(DomainError): ...


class Forbidden(DomainError): ...


class AlreadyExists(DomainError): ...


class Conflict(DomainError):
    """The request is valid but the current state rejects it (busy, wrong status, stale version)."""


class Overloaded(DomainError):
    """Too much work is already waiting; the caller should back off and retry."""
