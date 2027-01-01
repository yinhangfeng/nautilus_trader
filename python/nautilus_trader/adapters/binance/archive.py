# -------------------------------------------------------------------------------------------------
#  Copyright (C) 2015-2026 Nautech Systems Pty Ltd. All rights reserved.
#  https://nautechsystems.io
#
#  Licensed under the GNU Lesser General Public License Version 3.0 (the "License");
#  You may not use this file except in compliance with the License.
#  You may obtain a copy of the License at https://www.gnu.org/licenses/lgpl-3.0.en.html
#
#  Unless required by applicable law or agreed to in writing, software
#  distributed under the License is distributed on an "AS IS" BASIS,
#  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#  See the License for the specific language governing permissions and
#  limitations under the License.
# -------------------------------------------------------------------------------------------------
"""
Historical kline archive loading for the Binance adapter.
"""

import asyncio
from typing import Any

from nautilus_trader._libnautilus.binance import BinanceProductType
from nautilus_trader._libnautilus.binance import _load_binance_kline_archive
from nautilus_trader._libnautilus.binance import _load_binance_kline_rest


async def load_binance_kline_archive(
    product_type: BinanceProductType,
    bar_type: str,
    day: str,
    price_precision: int,
    size_precision: int,
    proxy_url: str | None = None,
    base_url: str | None = None,
) -> dict[str, Any] | None:
    """
    Load one Binance public daily Kline archive.

    Downloads and checksums the daily ZIP for the given product type, bar type,
    and UTC day, then parses its CSV rows into ``BinanceBar`` objects. Returns
    ``None`` when the archive does not exist (HTTP 404), allowing callers to
    fall back to the adapter's REST kline request.

    Parameters
    ----------
    product_type : BinanceProductType
        Spot or USD-M futures product type.
    bar_type : str
        External bar type string, for example
        ``BTCUSDT.BINANCE-1-MINUTE-LAST-EXTERNAL``.
    day : str
        UTC day in ``YYYY-MM-DD`` format.
    price_precision : int
        Instrument price precision in decimal places.
    size_precision : int
        Instrument size precision in decimal places.
    proxy_url : str | None, optional
        Optional HTTP proxy URL.
    base_url : str | None, optional
        Optional archive host override, defaulting to ``https://data.binance.vision``.

    Returns
    -------
    dict[str, Any] | None
        A dictionary with ``source_url``, ``checksum_url``, ``checksum_verified``,
        ``raw_zip`` (bytes), and ``bars`` (list of ``BinanceBar``), or ``None``.

    """
    return await asyncio.to_thread(
        _load_binance_kline_archive,
        product_type,
        bar_type,
        day,
        price_precision,
        size_precision,
        proxy_url,
        base_url,
    )


async def load_binance_kline_rest(
    product_type: BinanceProductType,
    bar_type: str,
    start_ms: int,
    end_ms: int,
    price_precision: int,
    size_precision: int,
    limit: int | None = None,
    proxy_url: str | None = None,
    api_base_url: str | None = None,
) -> list[Any]:
    """
    Fetch Binance klines through the adapter's official REST client.

    This is the fallback path when a daily archive is unavailable or the day has not
    closed yet. The returned ``BinanceBar`` objects use the adapter's close-time
    ``ts_event`` and close-boundary ``ts_init`` conventions.

    """
    return await asyncio.to_thread(
        _load_binance_kline_rest,
        product_type,
        bar_type,
        start_ms,
        end_ms,
        limit,
        price_precision,
        size_precision,
        proxy_url,
        api_base_url,
    )
