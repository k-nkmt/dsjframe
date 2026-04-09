from __future__ import annotations


class DsjframeError(Exception):
    def __init__(self, message: str, **context: object) -> None:
        super().__init__(message)
        self.message = message
        self.context = context


class DataValidationError(DsjframeError):
    pass


class UnsupportedTypeError(DsjframeError):
    pass


class MissingDependencyError(DsjframeError):
    pass


class DefineXmlError(DsjframeError):
    pass