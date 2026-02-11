"""PumpFun and Solana integration for price data and trading."""

import asyncio
import time
from dataclasses import dataclass
from typing import Optional

import httpx

from config import get_settings
from utils.logger import get_logger
from utils.rate_limiter import RateLimiter

logger = get_logger("crypto_bot.pumpfun")


@dataclass
class TokenVerification:
    """Result of token verification."""
    is_valid: bool
    is_pumpfun: bool
    is_solana: bool
    symbol: str
    name: str
    address: Optional[str]
    price_sol: Optional[float]
    market_cap_usd: Optional[float]
    liquidity_usd: Optional[float]
    volume_24h_usd: Optional[float]
    price_change_24h: Optional[float]
    dex: str  # "pumpfun", "raydium", "orca", "unknown"
    reason: str  # Why valid/invalid


class PumpFunClient:
    """
    Client for interacting with PumpFun and fetching Solana token data.

    Currently implements price fetching. Live trading requires additional
    implementation with wallet signing.
    """

    # PumpFun API endpoints
    PUMPFUN_API = "https://frontend-api.pump.fun"

    # Jupiter API for broader price data
    JUPITER_PRICE_API = "https://price.jup.ag/v4"

    # DexScreener API for additional data
    DEXSCREENER_API = "https://api.dexscreener.com/latest"

    def __init__(self, rpc_url: Optional[str] = None):
        """
        Initialize the PumpFun client.

        Args:
            rpc_url: Solana RPC URL (optional)
        """
        settings = get_settings()
        self.rpc_url = rpc_url or settings.solana.rpc_url

        # Rate limiters for different APIs
        self._pumpfun_limiter = RateLimiter(requests_per_second=2.0, burst_size=5)
        self._jupiter_limiter = RateLimiter(requests_per_second=5.0, burst_size=10)
        self._dexscreener_limiter = RateLimiter(requests_per_second=1.0, burst_size=3)

        # HTTP client
        self._client: Optional[httpx.AsyncClient] = None

        # Price cache (token_address -> (price, timestamp))
        self._price_cache: dict[str, tuple[float, float]] = {}
        self._cache_ttl = 30  # seconds

        # Failed verification cache (symbol -> timestamp)
        # Prevents retrying tokens that consistently fail verification
        self._failed_verification_cache: dict[str, float] = {}
        self._failed_verification_ttl = settings.trading.risk.failed_verification_cache_minutes * 60

    async def _get_client(self) -> httpx.AsyncClient:
        """Get or create HTTP client."""
        if self._client is None or self._client.is_closed:
            self._client = httpx.AsyncClient(
                timeout=30.0,
                headers={"User-Agent": "CryptoSentimentBot/1.0"},
            )
        return self._client

    async def close(self) -> None:
        """Close the HTTP client."""
        if self._client and not self._client.is_closed:
            await self._client.aclose()

    async def get_token_price(self, token_address: str) -> Optional[float]:
        """
        Get current token price in SOL.

        Tries multiple sources: PumpFun, Jupiter, DexScreener.

        Args:
            token_address: Token mint address

        Returns:
            Price in SOL or None if unavailable
        """
        import time

        # Validate address
        if not token_address or len(token_address) < 32 or token_address == "unknown":
            return None

        # Check cache (including negative cache for failed lookups)
        if token_address in self._price_cache:
            price, timestamp = self._price_cache[token_address]
            if time.time() - timestamp < self._cache_ttl:
                return price

        # Try PumpFun first (for pump.fun tokens)
        price = await self._get_pumpfun_price(token_address)
        if price is not None:
            self._price_cache[token_address] = (price, time.time())
            return price

        # Try Jupiter
        price = await self._get_jupiter_price(token_address)
        if price is not None:
            self._price_cache[token_address] = (price, time.time())
            return price

        # Try DexScreener
        price = await self._get_dexscreener_price(token_address)
        if price is not None:
            self._price_cache[token_address] = (price, time.time())
            return price

        # Cache the failure to avoid repeated lookups
        self._price_cache[token_address] = (None, time.time())
        logger.debug(f"Could not fetch price for {token_address[:16]}...")
        return None

    async def _get_pumpfun_price(self, token_address: str) -> Optional[float]:
        """Get price from PumpFun API."""
        try:
            await self._pumpfun_limiter.acquire_async()
            client = await self._get_client()

            response = await client.get(
                f"{self.PUMPFUN_API}/coins/{token_address}"
            )

            if response.status_code == 200:
                data = response.json()
                # PumpFun returns price in various formats
                if "price" in data:
                    return float(data["price"])
                elif "usd_market_cap" in data and "total_supply" in data:
                    # Calculate from market cap
                    supply = float(data.get("total_supply", 0))
                    if supply > 0:
                        usd_price = float(data["usd_market_cap"]) / supply
                        # Convert to SOL (rough estimate)
                        sol_price = await self._get_sol_price()
                        if sol_price:
                            return usd_price / sol_price

            return None

        except Exception as e:
            logger.debug(f"PumpFun price fetch failed for {token_address}: {e}")
            return None

    async def _get_jupiter_price(self, token_address: str) -> Optional[float]:
        """Get price from Jupiter API."""
        try:
            await self._jupiter_limiter.acquire_async()
            client = await self._get_client()

            # Jupiter returns prices in USD by default
            response = await client.get(
                f"{self.JUPITER_PRICE_API}/price",
                params={"ids": token_address},
            )

            if response.status_code == 200:
                data = response.json()
                if "data" in data and token_address in data["data"]:
                    usd_price = float(data["data"][token_address]["price"])
                    # Convert to SOL
                    sol_price = await self._get_sol_price()
                    if sol_price:
                        return usd_price / sol_price

            return None

        except Exception as e:
            logger.debug(f"Jupiter price fetch failed for {token_address}: {e}")
            return None

    async def _get_dexscreener_price(self, token_address: str) -> Optional[float]:
        """Get price from DexScreener API."""
        try:
            await self._dexscreener_limiter.acquire_async()
            client = await self._get_client()

            response = await client.get(
                f"{self.DEXSCREENER_API}/dex/tokens/{token_address}"
            )

            if response.status_code == 200:
                data = response.json()
                pairs = data.get("pairs", [])

                # Find Solana pair
                for pair in pairs:
                    if pair.get("chainId") == "solana":
                        price_native = pair.get("priceNative")
                        if price_native:
                            return float(price_native)

            return None

        except Exception as e:
            logger.debug(f"DexScreener price fetch failed for {token_address}: {e}")
            return None

    async def _get_sol_price(self) -> Optional[float]:
        """Get SOL price in USD."""
        sol_mint = "So11111111111111111111111111111111111111112"

        try:
            await self._jupiter_limiter.acquire_async()
            client = await self._get_client()

            response = await client.get(
                f"{self.JUPITER_PRICE_API}/price",
                params={"ids": sol_mint},
            )

            if response.status_code == 200:
                data = response.json()
                if "data" in data and sol_mint in data["data"]:
                    return float(data["data"][sol_mint]["price"])

            return None

        except Exception as e:
            logger.debug(f"SOL price fetch failed: {e}")
            return None

    async def get_token_info(self, token_address: str) -> Optional[dict]:
        """
        Get token information from PumpFun.

        Args:
            token_address: Token mint address

        Returns:
            Token info dict or None
        """
        try:
            await self._pumpfun_limiter.acquire_async()
            client = await self._get_client()

            response = await client.get(
                f"{self.PUMPFUN_API}/coins/{token_address}"
            )

            if response.status_code == 200:
                data = response.json()
                return {
                    "symbol": data.get("symbol"),
                    "name": data.get("name"),
                    "description": data.get("description"),
                    "image_uri": data.get("image_uri"),
                    "market_cap": data.get("usd_market_cap"),
                    "total_supply": data.get("total_supply"),
                    "creator": data.get("creator"),
                    "created_timestamp": data.get("created_timestamp"),
                    "complete": data.get("complete", False),  # Bonding curve complete
                    "king_of_the_hill_timestamp": data.get("king_of_the_hill_timestamp"),
                }

            return None

        except Exception as e:
            logger.error(f"Failed to get token info for {token_address}: {e}")
            return None

    async def get_trending_tokens(self, limit: int = 20) -> list[dict]:
        """
        Get trending tokens from PumpFun.

        Args:
            limit: Maximum number of tokens to return

        Returns:
            List of token info dicts
        """
        try:
            await self._pumpfun_limiter.acquire_async()
            client = await self._get_client()

            response = await client.get(
                f"{self.PUMPFUN_API}/coins/king-of-the-hill",
                params={"limit": limit},
            )

            if response.status_code == 200:
                data = response.json()
                return data if isinstance(data, list) else []

            return []

        except Exception as e:
            logger.error(f"Failed to get trending tokens: {e}")
            return []

    async def get_new_tokens(self, limit: int = 20) -> list[dict]:
        """
        Get newly created tokens from PumpFun.

        Args:
            limit: Maximum number of tokens to return

        Returns:
            List of token info dicts
        """
        try:
            await self._pumpfun_limiter.acquire_async()
            client = await self._get_client()

            response = await client.get(
                f"{self.PUMPFUN_API}/coins",
                params={
                    "limit": limit,
                    "sort": "created_timestamp",
                    "order": "desc",
                },
            )

            if response.status_code == 200:
                data = response.json()
                return data if isinstance(data, list) else []

            return []

        except Exception as e:
            logger.error(f"Failed to get new tokens: {e}")
            return []

    async def search_token(self, query: str) -> list[dict]:
        """
        Search for tokens by name or symbol.

        Args:
            query: Search query

        Returns:
            List of matching token info dicts
        """
        try:
            await self._pumpfun_limiter.acquire_async()
            client = await self._get_client()

            response = await client.get(
                f"{self.PUMPFUN_API}/coins/search",
                params={"query": query},
            )

            if response.status_code == 200:
                data = response.json()
                return data if isinstance(data, list) else []

            return []

        except Exception as e:
            logger.error(f"Token search failed for '{query}': {e}")
            return []

    async def get_token_address_by_symbol(self, symbol: str) -> Optional[str]:
        """
        Try to find a token address by its symbol.

        Note: This is not reliable as multiple tokens can have the same symbol.

        Args:
            symbol: Token symbol

        Returns:
            Token address or None
        """
        results = await self.search_token(symbol)

        for token in results:
            if token.get("symbol", "").upper() == symbol.upper():
                return token.get("mint")

        return None

    async def verify_token(self, symbol: str, address: Optional[str] = None) -> TokenVerification:
        """
        Verify a token exists and is tradeable on Solana DEXes.

        Checks PumpFun first, then DexScreener for broader coverage.
        Uses caching to avoid retrying failed verifications repeatedly.

        Args:
            symbol: Token symbol (e.g., "BONK")
            address: Optional token address if known

        Returns:
            TokenVerification with details
        """
        # Check failed verification cache
        cache_key = f"{symbol.upper()}:{address or 'none'}"
        if cache_key in self._failed_verification_cache:
            cached_time = self._failed_verification_cache[cache_key]
            if time.time() - cached_time < self._failed_verification_ttl:
                logger.debug(f"Skipping {symbol}: cached as failed verification")
                return TokenVerification(
                    is_valid=False,
                    is_pumpfun=False,
                    is_solana=False,
                    symbol=symbol,
                    name="",
                    address=address,
                    price_sol=None,
                    market_cap_usd=None,
                    liquidity_usd=None,
                    volume_24h_usd=None,
                    price_change_24h=None,
                    dex="unknown",
                    reason="Cached: previously failed verification"
                )

        # Default invalid result
        invalid = TokenVerification(
            is_valid=False,
            is_pumpfun=False,
            is_solana=False,
            symbol=symbol,
            name="",
            address=address,
            price_sol=None,
            market_cap_usd=None,
            liquidity_usd=None,
            volume_24h_usd=None,
            price_change_24h=None,
            dex="unknown",
            reason="Not found"
        )

        # Try PumpFun first
        pumpfun_result = await self._verify_on_pumpfun(symbol, address)
        if pumpfun_result and pumpfun_result.is_valid:
            return pumpfun_result

        # Try DexScreener for broader Solana coverage
        dexscreener_result = await self._verify_on_dexscreener(symbol, address)
        if dexscreener_result and dexscreener_result.is_valid:
            return dexscreener_result

        # Cache the failed verification
        self._failed_verification_cache[cache_key] = time.time()
        logger.debug(f"Cached failed verification for {symbol}")

        return invalid

    async def _verify_on_pumpfun(self, symbol: str, address: Optional[str] = None) -> Optional[TokenVerification]:
        """Verify token on PumpFun."""
        try:
            # If we have an address, check it directly
            if address:
                info = await self.get_token_info(address)
                if info and info.get("symbol"):
                    price = await self._get_pumpfun_price(address)
                    return TokenVerification(
                        is_valid=True,
                        is_pumpfun=True,
                        is_solana=True,
                        symbol=info.get("symbol", symbol),
                        name=info.get("name", ""),
                        address=address,
                        price_sol=price,
                        market_cap_usd=info.get("market_cap"),
                        liquidity_usd=None,  # PumpFun uses bonding curve
                        volume_24h_usd=None,
                        price_change_24h=None,
                        dex="pumpfun",
                        reason="Verified on PumpFun"
                    )

            # Search by symbol
            results = await self.search_token(symbol)
            for token in results:
                if token.get("symbol", "").upper() == symbol.upper():
                    mint = token.get("mint")
                    if mint:
                        price = await self._get_pumpfun_price(mint)
                        return TokenVerification(
                            is_valid=True,
                            is_pumpfun=True,
                            is_solana=True,
                            symbol=token.get("symbol", symbol),
                            name=token.get("name", ""),
                            address=mint,
                            price_sol=price,
                            market_cap_usd=token.get("usd_market_cap"),
                            liquidity_usd=None,
                            volume_24h_usd=None,
                            price_change_24h=None,
                            dex="pumpfun",
                            reason="Found on PumpFun"
                        )

            return None

        except Exception as e:
            logger.debug(f"PumpFun verification failed for {symbol}: {e}")
            return None

    async def _verify_on_dexscreener(self, symbol: str, address: Optional[str] = None) -> Optional[TokenVerification]:
        """Verify token on DexScreener (covers Raydium, Orca, etc.)."""
        try:
            await self._dexscreener_limiter.acquire_async()
            client = await self._get_client()

            # Search by symbol
            response = await client.get(
                f"{self.DEXSCREENER_API}/dex/search",
                params={"q": symbol}
            )

            if response.status_code != 200:
                return None

            data = response.json()
            pairs = data.get("pairs", [])

            # Find Solana pairs matching the symbol
            for pair in pairs:
                if pair.get("chainId") != "solana":
                    continue

                base_token = pair.get("baseToken", {})
                quote_token = pair.get("quoteToken", {})

                # Check if symbol matches base token
                if base_token.get("symbol", "").upper() == symbol.upper():
                    token_address = base_token.get("address")

                    # Skip if we have an address and it doesn't match
                    if address and token_address != address:
                        continue

                    # Get liquidity and volume
                    liquidity = pair.get("liquidity", {}).get("usd", 0)
                    volume = pair.get("volume", {}).get("h24", 0)
                    price_change = pair.get("priceChange", {}).get("h24", 0)

                    # Determine DEX
                    dex_id = pair.get("dexId", "unknown")
                    dex_name = "raydium" if "raydium" in dex_id.lower() else \
                               "orca" if "orca" in dex_id.lower() else \
                               "meteora" if "meteora" in dex_id.lower() else dex_id

                    # Get price in SOL
                    price_native = pair.get("priceNative")
                    price_sol = float(price_native) if price_native else None

                    # Check minimum liquidity
                    min_liquidity = get_settings().trading.risk.min_liquidity_sol
                    sol_price = await self._get_sol_price() or 100
                    min_liquidity_usd = min_liquidity * sol_price

                    if liquidity < min_liquidity_usd:
                        return TokenVerification(
                            is_valid=False,
                            is_pumpfun=False,
                            is_solana=True,
                            symbol=symbol,
                            name=base_token.get("name", ""),
                            address=token_address,
                            price_sol=price_sol,
                            market_cap_usd=pair.get("fdv"),
                            liquidity_usd=liquidity,
                            volume_24h_usd=volume,
                            price_change_24h=price_change,
                            dex=dex_name,
                            reason=f"Liquidity too low: ${liquidity:.0f} < ${min_liquidity_usd:.0f}"
                        )

                    return TokenVerification(
                        is_valid=True,
                        is_pumpfun=False,
                        is_solana=True,
                        symbol=base_token.get("symbol", symbol),
                        name=base_token.get("name", ""),
                        address=token_address,
                        price_sol=price_sol,
                        market_cap_usd=pair.get("fdv"),
                        liquidity_usd=liquidity,
                        volume_24h_usd=volume,
                        price_change_24h=price_change,
                        dex=dex_name,
                        reason=f"Verified on {dex_name}"
                    )

            return None

        except Exception as e:
            logger.debug(f"DexScreener verification failed for {symbol}: {e}")
            return None

    async def verify_tokens_batch(self, symbols: list[str]) -> dict[str, TokenVerification]:
        """
        Verify multiple tokens at once.

        Args:
            symbols: List of token symbols

        Returns:
            Dict mapping symbol to TokenVerification
        """
        results = {}
        for symbol in symbols:
            results[symbol] = await self.verify_token(symbol)
            # Small delay to respect rate limits
            await asyncio.sleep(0.5)
        return results
