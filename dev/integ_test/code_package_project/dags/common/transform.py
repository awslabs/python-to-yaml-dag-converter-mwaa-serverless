import humanize


def describe(n: int) -> str:
    return humanize.intcomma(n)
