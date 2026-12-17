from typing import LiteralString, cast


def q(text: str) -> LiteralString:
    return cast(LiteralString, text)
