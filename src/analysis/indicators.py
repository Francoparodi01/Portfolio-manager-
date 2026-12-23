"""Indicators shared by scoring and the analytical reports."""


def rsi_simple(close, period: int = 14):
    """RSI with rolling arithmetic means, preserving the score's missingness.

    Accepts a Series or a DataFrame. An incomplete window or zero average loss
    remains NaN, as in the original score; consumers must not invent a value.
    """
    delta = close.diff()
    gain = delta.clip(lower=0).rolling(period).mean()
    loss = (-delta.clip(upper=0)).rolling(period).mean()
    rs = gain / loss.replace(0, float("nan"))
    return 100 - (100 / (1 + rs))
