"""Twitter/X data collector (placeholder for future implementation)."""

from typing import Optional

from utils.logger import get_logger

from .base import BaseCollector, MentionData

logger = get_logger("crypto_bot.twitter")


class TwitterCollector(BaseCollector):
    """
    Collector for Twitter/X posts and mentions.

    Note: Twitter API requires a paid plan ($100+/month for basic access).
    This is a placeholder implementation that can be extended when API access is obtained.
    """

    def __init__(
        self,
        api_key: Optional[str] = None,
        api_secret: Optional[str] = None,
        bearer_token: Optional[str] = None,
        hashtags: Optional[list[str]] = None,
        influencer_accounts: Optional[list[str]] = None,
    ):
        """
        Initialize the Twitter collector.

        Args:
            api_key: Twitter API key
            api_secret: Twitter API secret
            bearer_token: Twitter bearer token for API v2
            hashtags: List of hashtags to monitor
            influencer_accounts: List of accounts to monitor
        """
        # Twitter API v2 has 450 requests per 15 minutes for app-only auth
        super().__init__(requests_per_second=0.5)

        self.api_key = api_key
        self.api_secret = api_secret
        self.bearer_token = bearer_token
        self.hashtags = hashtags or ["#solana", "#memecoin", "#pumpfun"]
        self.influencer_accounts = influencer_accounts or []

        self._client = None
        self._connected = False

    @property
    def platform_name(self) -> str:
        return "twitter"

    async def is_connected(self) -> bool:
        """Check if connected to Twitter API."""
        if not self.bearer_token:
            logger.warning(
                "Twitter bearer token not configured. "
                "Twitter API requires a paid plan ($100+/month). "
                "Set TWITTER_BEARER_TOKEN in .env when you have API access."
            )
            return False

        # TODO: Implement actual connection check when API access is obtained
        # try:
        #     import tweepy
        #     self._client = tweepy.Client(bearer_token=self.bearer_token)
        #     self._client.get_me()
        #     self._connected = True
        # except Exception as e:
        #     logger.error(f"Failed to connect to Twitter API: {e}")
        #     self._connected = False

        return self._connected

    async def collect(self) -> list[MentionData]:
        """
        Collect mentions from Twitter.

        Returns:
            List of MentionData objects (empty until API access is configured)
        """
        if not await self.is_connected():
            logger.debug("Twitter collector not connected, skipping collection")
            return []

        mentions = []

        # TODO: Implement collection when API access is obtained
        # Example implementation:
        #
        # # Search for hashtags
        # for hashtag in self.hashtags:
        #     query = f"{hashtag} -is:retweet lang:en"
        #     tweets = self._client.search_recent_tweets(
        #         query=query,
        #         max_results=100,
        #         tweet_fields=["created_at", "public_metrics", "author_id"],
        #     )
        #     for tweet in tweets.data or []:
        #         tokens = self.extract_token_symbols(tweet.text)
        #         for token in tokens:
        #             mention = MentionData(
        #                 platform=self.platform_name,
        #                 token_symbol=token,
        #                 content=tweet.text,
        #                 author=str(tweet.author_id),
        #                 url=f"https://twitter.com/i/status/{tweet.id}",
        #                 upvotes=tweet.public_metrics.get("like_count", 0),
        #                 comments=tweet.public_metrics.get("reply_count", 0),
        #                 created_at=tweet.created_at,
        #                 metadata={
        #                     "tweet_id": tweet.id,
        #                     "retweets": tweet.public_metrics.get("retweet_count", 0),
        #                     "impressions": tweet.public_metrics.get("impression_count", 0),
        #                 },
        #             )
        #             mentions.append(mention)

        return mentions

    async def get_influencer_tweets(self, username: str, limit: int = 50) -> list[MentionData]:
        """
        Get recent tweets from an influencer account.

        Args:
            username: Twitter username
            limit: Maximum tweets to fetch

        Returns:
            List of MentionData (empty until API access is configured)
        """
        if not await self.is_connected():
            return []

        # TODO: Implement when API access is obtained
        return []

    async def search_token(self, token_symbol: str, limit: int = 100) -> list[MentionData]:
        """
        Search Twitter for mentions of a specific token.

        Args:
            token_symbol: Token symbol to search for
            limit: Maximum results

        Returns:
            List of MentionData (empty until API access is configured)
        """
        if not await self.is_connected():
            return []

        # TODO: Implement when API access is obtained
        return []
