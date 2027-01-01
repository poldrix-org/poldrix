"""The errors Studio shows as they are (main.py: a 400, or a 403 for Forbidden)."""


class ApiError(Exception):
    pass


class Forbidden(ApiError):
    """A refusal for lack of a role or right (403, "You don't have access"), not a mistake in what was asked (400)."""
