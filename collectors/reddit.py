"""Reddit data collector using public JSON endpoints (no API key required)."""

import asyncio
from datetime import datetime, timezone
from typing import Optional

import httpx

from config import get_settings
from utils.logger import get_logger
from utils.rate_limiter import RateLimiter

from .base import BaseCollector, MentionData

logger = get_logger("crypto_bot.reddit")


class RedditCollector(BaseCollector):
    """
    Collector for Reddit posts and comments using public JSON endpoints.

    Uses Reddit's public .json endpoints which don't require API credentials.
    Rate limited to be respectful of Reddit's servers.
    """

    BASE_URL = "https://www.reddit.com"

    def __init__(
        self,
        subreddits: Optional[list[str]] = None,
        post_limit: int = 25,
        comment_limit: int = 10,
    ):
        """
        Initialize the Reddit collector.

        Args:
            subreddits: List of subreddits to monitor
            post_limit: Maximum posts to fetch per subreddit
            comment_limit: Maximum comments to fetch per post
        """
        # Be conservative with rate limiting for public endpoints
        super().__init__(requests_per_second=0.5)

        settings = get_settings()

        self.subreddits = subreddits or settings.reddit.subreddits
        self.post_limit = min(post_limit or settings.reddit.post_limit, 25)  # Cap at 25
        self.comment_limit = min(comment_limit or settings.reddit.comment_limit, 10)

        self._client: Optional[httpx.AsyncClient] = None

    @property
    def platform_name(self) -> str:
        return "reddit"

    async def _get_client(self) -> httpx.AsyncClient:
        """Get or create HTTP client."""
        if self._client is None or self._client.is_closed:
            self._client = httpx.AsyncClient(
                timeout=30.0,
                headers={
                    "User-Agent": "CryptoSentimentBot/1.0 (educational project)",
                },
                follow_redirects=True,
            )
        return self._client

    async def is_connected(self) -> bool:
        """Check if we can reach Reddit."""
        try:
            client = await self._get_client()
            response = await client.get(f"{self.BASE_URL}/r/all.json?limit=1")
            return response.status_code == 200
        except Exception:
            return False

    async def collect(self) -> list[MentionData]:
        """
        Collect mentions from configured subreddits.

        Returns:
            List of MentionData objects
        """
        mentions = []

        for subreddit_name in self.subreddits:
            try:
                if not await self.wait_for_rate_limit():
                    break

                subreddit_mentions = await self._collect_from_subreddit(subreddit_name)
                mentions.extend(subreddit_mentions)

                logger.debug(
                    f"Collected {len(subreddit_mentions)} mentions from r/{subreddit_name}"
                )

            except Exception as e:
                logger.error(f"Error collecting from r/{subreddit_name}: {e}")
                continue

        logger.info(f"Total Reddit mentions collected: {len(mentions)}")
        return mentions

    async def _collect_from_subreddit(self, subreddit_name: str) -> list[MentionData]:
        """
        Collect mentions from a single subreddit using JSON endpoint.

        Args:
            subreddit_name: Name of the subreddit

        Returns:
            List of MentionData objects
        """
        mentions = []
        client = await self._get_client()

        # Fetch hot posts
        try:
            await self.wait_for_rate_limit()
            url = f"{self.BASE_URL}/r/{subreddit_name}/hot.json?limit={self.post_limit}"
            response = await client.get(url)

            if response.status_code != 200:
                logger.warning(f"Got status {response.status_code} from r/{subreddit_name}")
                return mentions

            data = response.json()
            posts = data.get("data", {}).get("children", [])

            for post_data in posts:
                post = post_data.get("data", {})
                post_mentions = self._process_post(post, subreddit_name)
                mentions.extend(post_mentions)

                # Fetch comments for posts with token mentions
                if post_mentions and self.comment_limit > 0:
                    post_id = post.get("id")
                    if post_id:
                        comment_mentions = await self._fetch_comments(
                            subreddit_name, post_id
                        )
                        mentions.extend(comment_mentions)

        except Exception as e:
            logger.error(f"Error fetching from r/{subreddit_name}: {e}")

        return mentions

    def _process_post(self, post: dict, subreddit: str) -> list[MentionData]:
        """
        Process a Reddit post and extract mentions.

        Args:
            post: Post data dict
            subreddit: Subreddit name

        Returns:
            List of MentionData for each token mentioned
        """
        mentions = []

        title = post.get("title", "")
        selftext = post.get("selftext", "")
        full_text = f"{title} {selftext}"

        # Extract token symbols
        tokens = self.extract_token_symbols(full_text)
        addresses = self.extract_solana_addresses(full_text)

        if not tokens:
            return mentions

        # Parse timestamp
        created_utc = post.get("created_utc", 0)
        created_at = datetime.fromtimestamp(created_utc, tz=timezone.utc) if created_utc else None

        # Create mention for each token found
        for token in tokens:
            mention = MentionData(
                platform=self.platform_name,
                token_symbol=token,
                content=full_text[:2000],
                author=post.get("author", "[deleted]"),
                url=f"https://reddit.com{post.get('permalink', '')}",
                upvotes=post.get("score", 0),
                comments=post.get("num_comments", 0),
                created_at=created_at,
                metadata={
                    "post_id": post.get("id"),
                    "subreddit": subreddit,
                    "title": title,
                    "is_self": post.get("is_self", True),
                    "upvote_ratio": post.get("upvote_ratio", 0),
                    "addresses_found": addresses,
                    "flair": post.get("link_flair_text"),
                },
            )
            mentions.append(mention)

        return mentions

    async def _fetch_comments(self, subreddit: str, post_id: str) -> list[MentionData]:
        """
        Fetch comments for a post.

        Args:
            subreddit: Subreddit name
            post_id: Post ID

        Returns:
            List of MentionData from comments
        """
        mentions = []

        try:
            await self.wait_for_rate_limit()
            client = await self._get_client()

            url = f"{self.BASE_URL}/r/{subreddit}/comments/{post_id}.json?limit={self.comment_limit}"
            response = await client.get(url)

            if response.status_code != 200:
                return mentions

            data = response.json()

            # Comments are in the second element of the response array
            if len(data) < 2:
                return mentions

            comments_data = data[1].get("data", {}).get("children", [])

            for comment_data in comments_data[:self.comment_limit]:
                if comment_data.get("kind") != "t1":  # t1 = comment
                    continue

                comment = comment_data.get("data", {})
                comment_mentions = self._process_comment(comment, subreddit, post_id)
                mentions.extend(comment_mentions)

        except Exception as e:
            logger.debug(f"Error fetching comments for {post_id}: {e}")

        return mentions

    def _process_comment(self, comment: dict, subreddit: str, post_id: str) -> list[MentionData]:
        """
        Process a single comment.

        Args:
            comment: Comment data dict
            subreddit: Subreddit name
            post_id: Parent post ID

        Returns:
            List of MentionData for tokens mentioned
        """
        mentions = []

        body = comment.get("body", "")
        if not body or body == "[deleted]" or body == "[removed]":
            return mentions

        # Extract token symbols
        tokens = self.extract_token_symbols(body)
        addresses = self.extract_solana_addresses(body)

        if not tokens:
            return mentions

        # Parse timestamp
        created_utc = comment.get("created_utc", 0)
        created_at = datetime.fromtimestamp(created_utc, tz=timezone.utc) if created_utc else None

        for token in tokens:
            mention = MentionData(
                platform=self.platform_name,
                token_symbol=token,
                content=body[:2000],
                author=comment.get("author", "[deleted]"),
                url=f"https://reddit.com{comment.get('permalink', '')}",
                upvotes=comment.get("score", 0),
                comments=0,
                created_at=created_at,
                metadata={
                    "comment_id": comment.get("id"),
                    "post_id": post_id,
                    "subreddit": subreddit,
                    "is_comment": True,
                    "addresses_found": addresses,
                },
            )
            mentions.append(mention)

        return mentions

    async def search_token(self, token_symbol: str, limit: int = 25) -> list[MentionData]:
        """
        Search Reddit for mentions of a specific token.

        Args:
            token_symbol: Token symbol to search for
            limit: Maximum results

        Returns:
            List of MentionData
        """
        mentions = []
        search_query = f"${token_symbol}"

        try:
            client = await self._get_client()

            for subreddit_name in self.subreddits:
                await self.wait_for_rate_limit()

                url = f"{self.BASE_URL}/r/{subreddit_name}/search.json"
                params = {
                    "q": search_query,
                    "restrict_sr": "true",
                    "limit": limit // len(self.subreddits),
                    "sort": "new",
                }

                response = await client.get(url, params=params)

                if response.status_code == 200:
                    data = response.json()
                    posts = data.get("data", {}).get("children", [])

                    for post_data in posts:
                        post = post_data.get("data", {})
                        post_mentions = self._process_post(post, subreddit_name)
                        mentions.extend(post_mentions)

        except Exception as e:
            logger.error(f"Error searching for {token_symbol}: {e}")

        return mentions

    async def close(self) -> None:
        """Close the HTTP client."""
        if self._client and not self._client.is_closed:
            await self._client.aclose()
