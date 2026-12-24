from collections.abc import Sequence
from os import PathLike

def link_names(paths: Sequence[str | PathLike[str]], threads: int) -> list[str]: ...
